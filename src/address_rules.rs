//! Where account addresses sit in indexed rows, and visiting each of them.
//!
//! Used by per-org sealing (`crate::sync::org_seal`): every account address an org's copy
//! holds is replaced by a one-way token before it is stored. The slots are:
//! - a transaction's and a receipt's `from` and `fee_payer`;
//! - a transaction's `to`, unless that address emitted a log in the same transaction (then it is
//!   a contract, such as the token a transfer moves) or is kept;
//! - the address topics and data words of the configured events;
//! - the address arguments of the configured calls, in a transaction's input and in each call of
//!   a batched transaction;
//! - each batched call's `to`, by the same rule as a transaction's `to`.
//!
//! Contract addresses (a log's `address`, `contract_address`, `fee_token`), the zero address
//! (mints and burns) and the `keep` addresses are never visited.

use crate::types::{LogRow, ReceiptRow, TxRow};
use alloy::primitives::keccak256;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fmt,
};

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

/// Token transfers, approvals, mints and burns.
pub fn default_events() -> Vec<EventRule> {
    vec![
        event("Transfer(address,address,uint256)", &[1, 2]),
        event("TransferWithMemo(address,address,uint256,bytes32)", &[1, 2]),
        event("Approval(address,address,uint256)", &[1, 2]),
        event("Mint(address,uint256)", &[1]),
        event("Burn(address,uint256)", &[1]),
    ]
}

/// Token transfer, approve and mint calls, with and without memo.
pub fn default_calls() -> Vec<CallRule> {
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

/// The address slots of rows.
#[derive(Clone)]
pub struct AddressRules {
    events: HashMap<[u8; 32], (Vec<usize>, Vec<usize>)>,
    calls: HashMap<[u8; 4], Vec<usize>>,
    keep: HashSet<[u8; 20]>,
}

impl fmt::Debug for AddressRules {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AddressRules")
            .field("events", &self.events.len())
            .field("calls", &self.calls.len())
            .field("keep", &self.keep.len())
            .finish()
    }
}

impl AddressRules {
    /// Rules for these events and calls, never visiting `keep` or the zero address.
    pub fn new(events: &[EventRule], calls: &[CallRule], keep: &[String]) -> Result<Self> {
        let mut rules = Self {
            events: HashMap::new(),
            calls: HashMap::new(),
            keep: HashSet::from([[0u8; 20]]),
        };
        for rule in events {
            rules.add_event(
                keccak256(rule.signature.as_bytes()).0,
                &rule.topics,
                &rule.data_words,
            );
        }
        for rule in calls {
            let hash = keccak256(rule.signature.as_bytes());
            rules
                .calls
                .insert([hash[0], hash[1], hash[2], hash[3]], rule.args.clone());
        }
        for address in keep {
            let bytes = hex::decode(address.trim_start_matches("0x"))
                .ok()
                .and_then(|bytes| <[u8; 20]>::try_from(bytes).ok())
                .with_context(|| format!("keep: {address} is not an address"))?;
            rules.keep.insert(bytes);
        }
        Ok(rules)
    }

    /// The default rules.
    pub fn with_defaults() -> Self {
        Self::new(&default_events(), &default_calls(), &[]).expect("the defaults are valid")
    }

    /// Adds an event by its topic0. Slots it already has are not added twice.
    pub fn add_event(&mut self, topic0: [u8; 32], topics: &[usize], data_words: &[usize]) {
        let entry = self.events.entry(topic0).or_default();
        for topic in topics {
            if !entry.0.contains(topic) {
                entry.0.push(*topic);
            }
        }
        for word in data_words {
            if !entry.1.contains(word) {
                entry.1.push(*word);
            }
        }
    }

    /// Whether an address is never visited.
    pub fn kept(&self, address: &[u8]) -> bool {
        <[u8; 20]>::try_from(address).is_ok_and(|address| self.keep.contains(&address))
    }

    /// Every distinct address the rows hold in a slot.
    pub fn collect(
        &self,
        txs: &[TxRow],
        logs: &[LogRow],
        receipts: &[ReceiptRow],
    ) -> BTreeSet<[u8; 20]> {
        let (mut txs, mut logs, mut receipts) = (txs.to_vec(), logs.to_vec(), receipts.to_vec());
        let mut found = BTreeSet::new();
        self.visit(&mut txs, &mut logs, &mut receipts, &mut |slot| {
            if let Ok(address) = <[u8; 20]>::try_from(&*slot) {
                found.insert(address);
            }
        });
        found
    }

    /// Replaces every address in a slot with `map`'s value for it (left as it is when `map` has
    /// none).
    pub fn rewrite(
        &self,
        txs: &mut [TxRow],
        logs: &mut [LogRow],
        receipts: &mut [ReceiptRow],
        map: &HashMap<[u8; 20], [u8; 20]>,
    ) {
        self.visit(txs, logs, receipts, &mut |slot| {
            if let Some(token) = <[u8; 20]>::try_from(&*slot).ok().and_then(|a| map.get(&a)) {
                slot.copy_from_slice(token);
            }
        });
    }

    fn visit(
        &self,
        txs: &mut [TxRow],
        logs: &mut [LogRow],
        receipts: &mut [ReceiptRow],
        f: &mut dyn FnMut(&mut [u8]),
    ) {
        // A transaction's `to` that emitted a log in it is a contract.
        let emitters: HashSet<(i64, i32, Vec<u8>)> = logs
            .iter()
            .map(|log| (log.block_num, log.tx_idx, log.address.clone()))
            .collect();
        for tx in txs.iter_mut() {
            self.slot(&mut tx.from, f);
            if let Some(payer) = &mut tx.fee_payer {
                self.slot(payer, f);
            }
            if let Some(to) = &mut tx.to
                && !emitters.contains(&(tx.block_num, tx.idx, to.clone()))
            {
                self.slot(to, f);
            }
            self.calldata(&mut tx.input, f);
            if let Some(calls) = &mut tx.calls {
                let (block, idx) = (tx.block_num, tx.idx);
                let emitted = |to: &[u8]| emitters.contains(&(block, idx, to.to_vec()));
                self.calls_json(calls, &emitted, f);
            }
        }
        for log in logs.iter_mut() {
            self.log(log, f);
        }
        for receipt in receipts.iter_mut() {
            self.slot(&mut receipt.from, f);
            if let Some(payer) = &mut receipt.fee_payer {
                self.slot(payer, f);
            }
            if let Some(to) = &mut receipt.to
                && !emitters.contains(&(receipt.block_num, receipt.tx_idx, to.clone()))
            {
                self.slot(to, f);
            }
        }
    }

    fn slot(&self, address: &mut [u8], f: &mut dyn FnMut(&mut [u8])) {
        if address.len() == 20 && !self.kept(address) {
            f(address);
        }
    }

    /// A 32-byte ABI word holding an address: 12 zero bytes, then the address.
    fn word(&self, word: &mut [u8], f: &mut dyn FnMut(&mut [u8])) {
        if word.len() == 32 && word[..12].iter().all(|b| *b == 0) {
            self.slot(&mut word[12..], f);
        }
    }

    fn calldata(&self, input: &mut [u8], f: &mut dyn FnMut(&mut [u8])) {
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
                self.word(word, f);
            }
        }
    }

    /// Batched calls serialize each call's input as a 0x-hex string under `input` or `data`, and
    /// its target under `to` (visited unless it emitted a log in the transaction).
    fn calls_json(
        &self,
        calls: &mut serde_json::Value,
        emitted: &dyn Fn(&[u8]) -> bool,
        f: &mut dyn FnMut(&mut [u8]),
    ) {
        let Some(calls) = calls.as_array_mut() else {
            return;
        };
        for call in calls {
            if let Some(text) = call.get("to").and_then(|v| v.as_str())
                && let Ok(to) = hex::decode(text.trim_start_matches("0x"))
                && to.len() == 20
                && !emitted(&to)
            {
                let mut slot = to.clone();
                self.slot(&mut slot, f);
                if slot != to {
                    call["to"] = serde_json::Value::String(format!("0x{}", hex::encode(slot)));
                }
            }
            for field in ["input", "data"] {
                let Some(text) = call.get(field).and_then(|v| v.as_str()) else {
                    continue;
                };
                let Ok(mut bytes) = hex::decode(text.trim_start_matches("0x")) else {
                    continue;
                };
                self.calldata(&mut bytes, f);
                call[field] = serde_json::Value::String(format!("0x{}", hex::encode(bytes)));
            }
        }
    }

    fn log(&self, log: &mut LogRow, f: &mut dyn FnMut(&mut [u8])) {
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
                self.word(topic, f);
            }
        }
        for &word in words {
            if let Some(slice) = log.data.get_mut(32 * word..32 * word + 32) {
                self.word(slice, f);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn word(address: &[u8]) -> Vec<u8> {
        let mut word = vec![0u8; 12];
        word.extend_from_slice(address);
        word
    }

    fn map_all(
        rules: &AddressRules,
        txs: &mut [TxRow],
        logs: &mut [LogRow],
        receipts: &mut [ReceiptRow],
    ) {
        let map: HashMap<[u8; 20], [u8; 20]> = rules
            .collect(txs, logs, receipts)
            .into_iter()
            .map(|a| (a, a.map(|b| b ^ 0xff)))
            .collect();
        rules.rewrite(txs, logs, receipts, &map);
    }

    fn log(
        topic0: [u8; 32],
        topics: [Option<Vec<u8>>; 3],
        data: Vec<u8>,
        address: [u8; 20],
    ) -> LogRow {
        LogRow {
            topic0: Some(topic0.to_vec()),
            topic1: topics[0].clone(),
            topic2: topics[1].clone(),
            topic3: topics[2].clone(),
            data,
            address: address.to_vec(),
            ..LogRow::default()
        }
    }

    #[test]
    fn rewrites_transfer_parties_but_not_the_contract_amount_or_zero() {
        let rules = AddressRules::with_defaults();
        let (from, to, token) = ([0x01; 20], [0x02; 20], [0xcc; 20]);
        let mut amount = vec![0u8; 32];
        amount[31] = 100;
        let transfer = keccak256("Transfer(address,address,uint256)").0;
        let mut logs = vec![
            log(
                transfer,
                [Some(word(&from)), Some(word(&to)), None],
                amount.clone(),
                token,
            ),
            log(
                transfer,
                [Some(word(&[0; 20])), Some(word(&to)), None],
                amount.clone(),
                token,
            ),
        ];
        let mut txs = vec![TxRow {
            from: from.to_vec(),
            to: Some(token.to_vec()),
            ..TxRow::default()
        }];
        map_all(&rules, &mut txs, &mut logs, &mut []);
        assert_eq!(
            logs[0].topic1.as_deref().unwrap(),
            word(&from.map(|b| b ^ 0xff))
        );
        assert_eq!(
            logs[0].topic2.as_deref().unwrap(),
            word(&to.map(|b| b ^ 0xff))
        );
        assert_eq!(logs[0].address, token.to_vec(), "the token contract stays");
        assert_eq!(logs[0].data, amount, "the amount stays");
        assert_eq!(
            logs[1].topic1.as_deref().unwrap(),
            word(&[0; 20]),
            "mints stay visible"
        );
        assert_eq!(txs[0].from, from.map(|b| b ^ 0xff).to_vec());
        assert_eq!(
            txs[0].to.as_deref().unwrap(),
            token,
            "a to that emitted a log is a contract"
        );
    }

    #[test]
    fn rewrites_a_plain_recipient_and_call_arguments() {
        let rules = AddressRules::with_defaults();
        let recipient = [0x05; 20];
        let selector = &keccak256("transfer(address,uint256)")[..4];
        let mut input = selector.to_vec();
        input.extend(word(&recipient));
        input.extend([0u8; 32]);
        let calls =
            serde_json::json!([{ "to": "0xcc", "input": format!("0x{}", hex::encode(&input)) }]);
        let mut txs = vec![TxRow {
            from: vec![0x07; 20],
            to: Some(vec![0x08; 20]),
            input: input.clone(),
            calls: Some(calls),
            ..TxRow::default()
        }];
        map_all(&rules, &mut txs, &mut [], &mut []);
        assert_eq!(
            txs[0].to.as_deref().unwrap(),
            [0x08 ^ 0xff; 20],
            "no log: an account"
        );
        assert_eq!(&txs[0].input[16..36], &[0x05 ^ 0xff; 20]);
        let json_input = txs[0].calls.as_ref().unwrap()[0]["input"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(json_input, format!("0x{}", hex::encode(&txs[0].input)));
    }

    #[test]
    fn rewrites_batched_call_targets_unless_they_emitted_a_log() {
        let rules = AddressRules::with_defaults();
        let (account, contract) = ([0x0a; 20], [0x0c; 20]);
        let hex_of = |a: [u8; 20]| format!("0x{}", hex::encode(a));
        let mut txs = vec![TxRow {
            from: vec![0x07; 20],
            calls: Some(serde_json::json!([
                { "to": hex_of(account), "input": "0x" },
                { "to": hex_of(contract), "input": "0x" },
                { "to": null, "input": "0x" },
            ])),
            ..TxRow::default()
        }];
        let mut logs = vec![LogRow {
            address: contract.to_vec(),
            ..LogRow::default()
        }];
        map_all(&rules, &mut txs, &mut logs, &mut []);
        let calls = txs[0].calls.as_ref().unwrap();
        assert_eq!(calls[0]["to"], hex_of(account.map(|b| b ^ 0xff)));
        assert_eq!(calls[1]["to"], hex_of(contract), "a contract stays");
        assert!(calls[2]["to"].is_null());
    }

    #[test]
    fn adding_an_event_twice_visits_its_slots_once() {
        let mut rules = AddressRules::new(&[], &[], &[]).unwrap();
        let topic0 = [0x01; 32];
        rules.add_event(topic0, &[1], &[0]);
        rules.add_event(topic0, &[1, 2], &[0]);
        assert_eq!(rules.events[&topic0], (vec![1, 2], vec![0]));
        let mut seen = 0;
        let mut logs = vec![log(
            topic0,
            [Some(word(&[0x03; 20])), Some(word(&[0x04; 20])), None],
            word(&[0x05; 20]),
            [0x09; 20],
        )];
        rules.visit(&mut [], &mut logs, &mut [], &mut |_| seen += 1);
        assert_eq!(seen, 3);
    }

    #[test]
    fn keeps_configured_addresses_and_parses_them() {
        let keep = format!("0x{}", "11".repeat(20));
        let rules = AddressRules::new(&default_events(), &default_calls(), &[keep]).unwrap();
        let mut txs = vec![TxRow {
            from: vec![0x11; 20],
            ..TxRow::default()
        }];
        map_all(&rules, &mut txs, &mut [], &mut []);
        assert_eq!(txs[0].from, vec![0x11; 20]);
        assert!(AddressRules::new(&[], &[], &["0x12".into()]).is_err());
    }
}
