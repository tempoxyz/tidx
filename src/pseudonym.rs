//! Optional reversible pseudonymization of account addresses at ingest.
//!
//! With `[chains.pseudonymize]` set, every account address an indexed row carries is replaced
//! before it is written, in PostgreSQL and ClickHouse alike, by a token of the same shape: FF1
//! (NIST SP 800-38G) with AES-256 over the address's 160 bits, keyed by a secret the operator
//! holds and tweaked by the chain id. The same address always gives the same token, so stored
//! tokens still join, group and index like addresses, column types do not change, and the
//! `abi_address` decoding of topics and calldata keeps working. Only a holder of the key can
//! turn a token back into an address (`tidx pseudonym decode`), and a reader of the database,
//! a backup or an archive copy without it sees tokens.
//!
//! What is replaced: transaction and receipt `from` and `fee_payer`, the address topics and
//! data words of the configured events, and the address arguments of the configured calls in a
//! transaction's input and in each call of a batched transaction. What is not: contract
//! addresses (a transaction's `to`, a log's `address`, `contract_address`, `fee_token`),
//! which identify contracts rather than accounts, and arguments of events or calls without a
//! rule. Defaults cover the token transfer, approval, mint and burn events and calls.
//!
//! What a token reveals: equality. Rows with the same token share an address within one key and
//! chain. Rotating the key changes every token, so it needs a reindex.

use crate::types::{LogRow, ReceiptRow, TxRow};
use aes::Aes256;
use alloy::primitives::keccak256;
use anyhow::{Context, Result, bail};
use fpe::ff1::{BinaryNumeralString, FF1};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    fmt,
};

/// `[chains.pseudonymize]`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PseudonymizeConfig {
    /// Environment variable holding the 32-byte key as 64 hex characters.
    pub key_env: String,
    /// Events whose address topics and data words are replaced. Defaults to token transfers,
    /// approvals, mints and burns.
    #[serde(default = "default_events")]
    pub events: Vec<EventRule>,
    /// Calls whose address arguments are replaced. Defaults to token transfer, approve and mint
    /// calls (with and without memo).
    #[serde(default = "default_calls")]
    pub calls: Vec<CallRule>,
    /// Addresses that are never replaced, such as well-known system contracts that derived
    /// tables match by address. The zero address is always kept: mints and burns are found by it.
    #[serde(default)]
    pub keep: Vec<String>,
}

/// An event and where its account addresses are.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EventRule {
    /// Canonical signature, such as `Transfer(address,address,uint256)`.
    pub signature: String,
    /// Indexed topics (1 to 3) that hold an address.
    #[serde(default)]
    pub topics: Vec<usize>,
    /// 32-byte words of the data that hold an address (static arguments only).
    #[serde(default)]
    pub data_words: Vec<usize>,
}

/// A call and where its account addresses are.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CallRule {
    /// Canonical signature, such as `transfer(address,uint256)`.
    pub signature: String,
    /// 32-byte argument words that hold an address (static arguments only).
    pub args: Vec<usize>,
}

fn event(signature: &str, topics: &[usize]) -> EventRule {
    EventRule {
        signature: signature.into(),
        topics: topics.to_vec(),
        data_words: vec![],
    }
}

fn call(signature: &str, args: &[usize]) -> CallRule {
    CallRule {
        signature: signature.into(),
        args: args.to_vec(),
    }
}

fn default_events() -> Vec<EventRule> {
    vec![
        event("Transfer(address,address,uint256)", &[1, 2]),
        event("Approval(address,address,uint256)", &[1, 2]),
        event("Mint(address,uint256)", &[1]),
        event("Burn(address,uint256)", &[1]),
    ]
}

fn default_calls() -> Vec<CallRule> {
    vec![
        call("transfer(address,uint256)", &[0]),
        call("transferWithMemo(address,uint256,bytes32)", &[0]),
        call("transferFrom(address,address,uint256)", &[0, 1]),
        call(
            "transferFromWithMemo(address,address,uint256,bytes32)",
            &[0, 1],
        ),
        call("approve(address,uint256)", &[0]),
        call("mint(address,uint256)", &[0]),
        call("mintWithMemo(address,uint256,bytes32)", &[0]),
    ]
}

/// Replaces account addresses in rows with their tokens.
pub struct Pseudonymizer {
    ff1: FF1<Aes256>,
    tweak: [u8; 8],
    events: HashMap<[u8; 32], (Vec<usize>, Vec<usize>)>,
    calls: HashMap<[u8; 4], Vec<usize>>,
    keep: HashSet<[u8; 20]>,
}

impl fmt::Debug for Pseudonymizer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pseudonymizer")
            .field("events", &self.events.len())
            .field("calls", &self.calls.len())
            .finish_non_exhaustive()
    }
}

impl Pseudonymizer {
    /// From the configuration, reading the key from its environment variable.
    pub fn from_config(config: &PseudonymizeConfig, chain_id: u64) -> Result<Self> {
        let hex_key = std::env::var(&config.key_env)
            .with_context(|| format!("pseudonymize.key_env: {} is not set", config.key_env))?;
        let key = parse_key(hex_key.trim())?;
        let mut pseudonymizer = Self::new(&key, chain_id, &config.events, &config.calls);
        for address in &config.keep {
            let bytes = hex::decode(address.trim_start_matches("0x"))
                .ok()
                .and_then(|bytes| <[u8; 20]>::try_from(bytes).ok())
                .with_context(|| format!("pseudonymize.keep: {address} is not an address"))?;
            pseudonymizer.keep.insert(bytes);
        }
        Ok(pseudonymizer)
    }

    /// Under `key` for `chain_id`, with these rules.
    pub fn new(key: &[u8; 32], chain_id: u64, events: &[EventRule], calls: &[CallRule]) -> Self {
        let events = events
            .iter()
            .map(|rule| {
                (
                    keccak256(rule.signature.as_bytes()).0,
                    (rule.topics.clone(), rule.data_words.clone()),
                )
            })
            .collect();
        let calls = calls
            .iter()
            .map(|rule| {
                let hash = keccak256(rule.signature.as_bytes());
                ([hash[0], hash[1], hash[2], hash[3]], rule.args.clone())
            })
            .collect();
        Self {
            ff1: FF1::<Aes256>::new(key, 2).expect("radix 2 is valid for FF1"),
            tweak: chain_id.to_be_bytes(),
            events,
            calls,
            keep: HashSet::from([[0u8; 20]]),
        }
    }

    /// With the default rules.
    pub fn with_defaults(key: &[u8; 32], chain_id: u64) -> Self {
        Self::new(key, chain_id, &default_events(), &default_calls())
    }

    /// The token of a 20-byte address.
    pub fn encode(&self, address: &[u8]) -> Option<[u8; 20]> {
        self.apply(address, true)
    }

    /// The address behind a 20-byte token.
    pub fn decode(&self, token: &[u8]) -> Option<[u8; 20]> {
        self.apply(token, false)
    }

    fn apply(&self, value: &[u8], forward: bool) -> Option<[u8; 20]> {
        if value.len() != 20 {
            return None;
        }
        let numeral = BinaryNumeralString::from_bytes_le(value);
        let out = if forward {
            self.ff1.encrypt(&self.tweak, &numeral)
        } else {
            self.ff1.decrypt(&self.tweak, &numeral)
        }
        .ok()?;
        out.to_bytes_le().try_into().ok()
    }

    fn kept(&self, address: &[u8]) -> bool {
        <[u8; 20]>::try_from(address).is_ok_and(|address| self.keep.contains(&address))
    }

    fn replace(&self, address: &mut Vec<u8>) {
        if self.kept(address) {
            return;
        }
        if let Some(token) = self.encode(address) {
            address.copy_from_slice(&token);
        }
    }

    /// Replaces a 32-byte ABI word holding an address (12 zero bytes, then the address). A word
    /// that is not one is left as it is.
    fn replace_word(&self, word: &mut [u8]) {
        if word.len() == 32
            && word[..12].iter().all(|b| *b == 0)
            && !self.kept(&word[12..])
            && let Some(token) = self.encode(&word[12..])
        {
            word[12..].copy_from_slice(&token);
        }
    }

    fn replace_calldata(&self, input: &mut [u8]) {
        if input.len() < 4 {
            return;
        }
        let selector: [u8; 4] = input[..4].try_into().expect("4 bytes");
        let Some(args) = self.calls.get(&selector) else {
            return;
        };
        for &arg in args {
            let start = 4 + 32 * arg;
            if let Some(word) = input.get_mut(start..start + 32) {
                self.replace_word(word);
            }
        }
    }

    /// Replaces the account addresses of a transaction.
    pub fn transaction(&self, tx: &mut TxRow) {
        self.replace(&mut tx.from);
        if let Some(payer) = &mut tx.fee_payer {
            self.replace(payer);
        }
        self.replace_calldata(&mut tx.input);
        if let Some(calls) = &mut tx.calls {
            self.replace_calls_json(calls);
        }
    }

    /// Batched calls serialize each call's input as a 0x-hex string under `input` or `data`.
    fn replace_calls_json(&self, calls: &mut serde_json::Value) {
        let Some(calls) = calls.as_array_mut() else {
            return;
        };
        for call in calls {
            for field in ["input", "data"] {
                let Some(text) = call.get(field).and_then(|v| v.as_str()) else {
                    continue;
                };
                let Ok(mut bytes) = hex::decode(text.trim_start_matches("0x")) else {
                    continue;
                };
                self.replace_calldata(&mut bytes);
                call[field] = serde_json::Value::String(format!("0x{}", hex::encode(bytes)));
            }
        }
    }

    /// Replaces the account addresses of a receipt.
    pub fn receipt(&self, receipt: &mut ReceiptRow) {
        self.replace(&mut receipt.from);
        if let Some(payer) = &mut receipt.fee_payer {
            self.replace(payer);
        }
    }

    /// Replaces the account addresses of a log.
    pub fn log(&self, log: &mut LogRow) {
        let Some(topic0) = log
            .topic0
            .as_deref()
            .and_then(|t| <[u8; 32]>::try_from(t).ok())
        else {
            return;
        };
        let Some((topics, words)) = self.events.get(&topic0) else {
            return;
        };
        for &index in topics {
            let topic = match index {
                1 => &mut log.topic1,
                2 => &mut log.topic2,
                3 => &mut log.topic3,
                _ => continue,
            };
            if let Some(topic) = topic {
                self.replace_word(topic);
            }
        }
        for &word in words {
            if let Some(slice) = log.data.get_mut(32 * word..32 * word + 32) {
                self.replace_word(slice);
            }
        }
    }

    /// Replaces the account addresses of a batch.
    pub fn batch(&self, txs: &mut [TxRow], logs: &mut [LogRow], receipts: &mut [ReceiptRow]) {
        for tx in txs {
            self.transaction(tx);
        }
        for log in logs {
            self.log(log);
        }
        for receipt in receipts {
            self.receipt(receipt);
        }
    }
}

/// A 32-byte key from 64 hex characters.
pub fn parse_key(text: &str) -> Result<[u8; 32]> {
    let bytes = hex::decode(text.trim_start_matches("0x")).context("the key is not hex")?;
    match <[u8; 32]>::try_from(bytes) {
        Ok(key) => Ok(key),
        Err(_) => bail!("the key must be 32 bytes (64 hex characters)"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    /// Vectors shared with other implementations of the same scheme: FF1-AES-256, radix 2 over
    /// the address's bits (least significant bit of each byte first), tweak the 8-byte big-endian
    /// chain id. Any implementation must give these tokens.
    const VECTORS: &[(&str, u64, &str, &str)] = &[
        (
            "1111111111111111111111111111111111111111111111111111111111111111",
            4217,
            "abababababababababababababababababababab",
            "13ce3775d9a10a5a33342ff7977c64d6d81227b9",
        ),
        (
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            1,
            "010e1b2835424f5c697683909daab7c4d1deebf8",
            "d6f102e3dde2e35263ec52916769d36bd74b08d1",
        ),
    ];

    fn word(address: &[u8]) -> Vec<u8> {
        let mut word = vec![0u8; 12];
        word.extend_from_slice(address);
        word
    }

    #[test]
    fn matches_the_shared_vectors() {
        for (key, chain_id, address, token) in VECTORS {
            let p = Pseudonymizer::with_defaults(&parse_key(key).unwrap(), *chain_id);
            let address = hex::decode(address).unwrap();
            let token = hex::decode(token).unwrap();
            assert_eq!(p.encode(&address).unwrap().as_slice(), token);
            assert_eq!(p.decode(&token).unwrap().as_slice(), address);
        }
    }

    #[test]
    fn tokens_depend_on_key_and_chain() {
        let address = [0xab; 20];
        let a = Pseudonymizer::with_defaults(&[1; 32], 1)
            .encode(&address)
            .unwrap();
        assert_ne!(a, address);
        assert_eq!(
            Pseudonymizer::with_defaults(&[1; 32], 1)
                .encode(&address)
                .unwrap(),
            a
        );
        assert_ne!(
            Pseudonymizer::with_defaults(&[1; 32], 2)
                .encode(&address)
                .unwrap(),
            a
        );
        assert_ne!(
            Pseudonymizer::with_defaults(&[2; 32], 1)
                .encode(&address)
                .unwrap(),
            a
        );
        assert!(
            Pseudonymizer::with_defaults(&[1; 32], 1)
                .encode(&[0; 32])
                .is_none()
        );
    }

    fn log(topic0: [u8; 32], topics: [Option<Vec<u8>>; 3], data: Vec<u8>) -> LogRow {
        LogRow {
            block_num: 1,
            block_timestamp: Utc::now(),
            log_idx: 0,
            tx_idx: 0,
            tx_hash: vec![0; 32],
            address: vec![0xcc; 20],
            selector: Some(topic0[..4].to_vec()),
            topic0: Some(topic0.to_vec()),
            topic1: topics[0].clone(),
            topic2: topics[1].clone(),
            topic3: topics[2].clone(),
            data,
            is_virtual_forward: false,
        }
    }

    #[test]
    fn replaces_transfer_topics_but_not_the_token_contract_or_amount() {
        let p = Pseudonymizer::with_defaults(&[3; 32], 1);
        let (from, to) = ([0x01; 20], [0x02; 20]);
        let amount = {
            let mut w = vec![0u8; 32];
            w[31] = 100;
            w
        };
        let topic0 = keccak256("Transfer(address,address,uint256)").0;
        let mut row = log(
            topic0,
            [Some(word(&from)), Some(word(&to)), None],
            amount.clone(),
        );
        p.log(&mut row);
        assert_eq!(
            row.topic1.as_deref().unwrap(),
            word(&p.encode(&from).unwrap())
        );
        assert_eq!(
            row.topic2.as_deref().unwrap(),
            word(&p.encode(&to).unwrap())
        );
        assert_eq!(row.address, vec![0xcc; 20], "the contract stays");
        assert_eq!(row.data, amount, "the amount stays");
        // An event without a rule is untouched.
        let other = keccak256("Paused(bool)").0;
        let mut untouched = log(other, [Some(word(&from)), None, None], vec![]);
        p.log(&mut untouched);
        assert_eq!(untouched.topic1.as_deref().unwrap(), word(&from));
    }

    #[test]
    fn replaces_call_arguments_in_input_and_batched_calls() {
        let p = Pseudonymizer::with_defaults(&[4; 32], 1);
        let recipient = [0x05; 20];
        let selector = &keccak256("transfer(address,uint256)")[..4];
        let mut input = selector.to_vec();
        input.extend(word(&recipient));
        input.extend([0u8; 31].into_iter().chain([7]));
        let expected = {
            let mut e = selector.to_vec();
            e.extend(word(&p.encode(&recipient).unwrap()));
            e.extend([0u8; 31].into_iter().chain([7]));
            e
        };
        let mut calls = serde_json::json!([{ "to": "0xcc", "value": "0x0", "input": format!("0x{}", hex::encode(&input)) }]);
        p.replace_calls_json(&mut calls);
        assert_eq!(calls[0]["input"], format!("0x{}", hex::encode(&expected)));
        assert_eq!(calls[0]["to"], "0xcc");
        let mut raw = input.clone();
        p.replace_calldata(&mut raw);
        assert_eq!(raw, expected);
        // A word that is not an address (high bytes set) is left alone.
        let mut odd = selector.to_vec();
        odd.extend([0xff; 32]);
        let before = odd.clone();
        p.replace_calldata(&mut odd);
        assert_eq!(odd, before);
    }

    #[test]
    fn keeps_the_zero_address_so_mints_and_burns_stay_visible() {
        let p = Pseudonymizer::with_defaults(&[5; 32], 1);
        let topic0 = keccak256("Transfer(address,address,uint256)").0;
        let holder = [0x09; 20];
        let mut mint = log(
            topic0,
            [Some(word(&[0; 20])), Some(word(&holder)), None],
            vec![],
        );
        p.log(&mut mint);
        assert_eq!(
            mint.topic1.as_deref().unwrap(),
            word(&[0; 20]),
            "mint source stays zero"
        );
        assert_eq!(
            mint.topic2.as_deref().unwrap(),
            word(&p.encode(&holder).unwrap())
        );
        let mut zero = vec![0u8; 20];
        p.replace(&mut zero);
        assert_eq!(zero, vec![0u8; 20]);
    }

    #[test]
    fn parses_keys() {
        assert!(parse_key(&"ab".repeat(32)).is_ok());
        assert!(parse_key(&format!("0x{}", "ab".repeat(32))).is_ok());
        assert!(parse_key("abc").is_err());
        assert!(parse_key(&"ab".repeat(31)).is_err());
    }
}
