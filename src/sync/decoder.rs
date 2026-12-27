use alloy::consensus::transaction::Recovered;
use alloy::consensus::{BlockHeader as _, Transaction as TransactionTrait, Typed2718};
use alloy::network::{ReceiptResponse, TransactionResponse};
use alloy::primitives::B256;
use chrono::{DateTime, TimeZone, Utc};
use tempo_alloy::primitives::transaction::{SignatureType, TempoSignature};

use crate::tempo::{Block, Log, Receipt, TempoTxEnvelope, Transaction};
use crate::types::{BlockRow, LogRow, ReceiptRow, TxRow};

pub fn timestamp_from_secs(secs: u64) -> DateTime<Utc> {
    Utc.timestamp_opt(secs as i64, 0)
        .single()
        .unwrap_or_else(|| Utc.timestamp_opt(0, 0).single().unwrap())
}

pub fn decode_block(block: &Block) -> BlockRow {
    let header = &block.header;
    let timestamp = timestamp_from_secs(header.timestamp());
    // Tempo headers carry a sub-second `timestampMillis`; the second-precision
    // `timestamp` alone cannot distinguish blocks produced within the same second.
    let timestamp_ms = i64::try_from(header.timestamp_millis).unwrap_or(i64::MAX);

    BlockRow {
        num: header.number() as i64,
        hash: header.hash.as_slice().to_vec(),
        parent_hash: header.parent_hash().as_slice().to_vec(),
        timestamp,
        timestamp_ms,
        gas_limit: header.gas_limit() as i64,
        gas_used: header.gas_used() as i64,
        miner: header.beneficiary().as_slice().to_vec(),
        extra_data: Some(header.extra_data().to_vec()),
        consensus_proposer: header
            .consensus_context
            .as_ref()
            .map(|consensus_context| B256::from(&consensus_context.proposer).0.to_vec()),
    }
}

pub fn decode_transaction(tx: &Transaction, block: &Block, idx: u32) -> TxRow {
    let block_timestamp = timestamp_from_secs(block.header.timestamp());
    let inner: &Recovered<TempoTxEnvelope> = &tx.inner;

    // Extract Tempo-specific fields if this is a 0x76 transaction
    let (nonce_key, fee_token, calls_json, call_count, valid_before, valid_after, signature_type) =
        if let TempoTxEnvelope::AA(aa_signed) = inner.as_ref() {
            let tempo_tx = aa_signed.tx();
            (
                tempo_tx.nonce_key.to_be_bytes_vec(),
                tempo_tx.fee_token.map(|a| a.as_slice().to_vec()),
                serde_json::to_value(&tempo_tx.calls).ok(),
                tempo_tx.calls.len() as i16,
                tempo_tx.valid_before.map(|v| v.get() as i64),
                tempo_tx.valid_after.map(|v| v.get() as i64),
                Some(signature_type_code(aa_signed.signature())),
            )
        } else {
            (vec![0u8; 32], None, None, 1, None, None, Some(0))
        };

    TxRow {
        block_num: block.header.number() as i64,
        block_timestamp,
        idx: idx as i32,
        hash: tx.tx_hash().as_slice().to_vec(),
        tx_type: inner.ty() as i16,
        from: inner.signer().as_slice().to_vec(),
        to: inner.to().map(|a| a.as_slice().to_vec()),
        value: inner.value().to_string(),
        input: inner.input().to_vec(),
        gas_limit: inner.gas_limit() as i64,
        max_fee_per_gas: inner.max_fee_per_gas().to_string(),
        max_priority_fee_per_gas: inner
            .max_priority_fee_per_gas()
            .map_or("0".into(), |v| v.to_string()),
        gas_used: None,
        nonce_key,
        nonce: inner.nonce() as i64,
        fee_token,
        fee_payer: None, // Recovered from receipt
        calls: calls_json,
        call_count,
        valid_before,
        valid_after,
        signature_type,
    }
}

/// Map a Tempo transaction signature to the stored `signature_type` code.
///
/// Keychain signatures are recorded by the access key's signature type. Configurable
/// accounts (TIP-1107), signing directly or as an access key, are recorded as `3`.
fn signature_type_code(signature: &TempoSignature) -> i16 {
    let signature_type = match signature {
        TempoSignature::Primitive(primitive) => primitive.signature_type(),
        TempoSignature::Keychain(keychain) => keychain.signature.signature_type(),
        TempoSignature::ConfigurableAccount(_) => SignatureType::ConfigurableAccount,
    };
    match signature_type {
        SignatureType::Secp256k1 => 0,
        SignatureType::P256 => 1,
        SignatureType::WebAuthn => 2,
        SignatureType::ConfigurableAccount => 3,
    }
}

pub fn decode_log(log: &Log, block_timestamp: DateTime<Utc>) -> LogRow {
    let topics = log.topics();
    let selector = topics.first().map(|s| s.as_slice().to_vec());

    LogRow {
        block_num: log.block_number.unwrap_or(0) as i64,
        block_timestamp,
        log_idx: log.log_index.unwrap_or(0) as i32,
        tx_idx: log.transaction_index.unwrap_or(0) as i32,
        tx_hash: log
            .transaction_hash
            .map(|h| h.as_slice().to_vec())
            .unwrap_or_default(),
        address: log.address().as_slice().to_vec(),
        selector,
        topic0: topics.first().map(|t| t.as_slice().to_vec()),
        topic1: topics.get(1).map(|t| t.as_slice().to_vec()),
        topic2: topics.get(2).map(|t| t.as_slice().to_vec()),
        topic3: topics.get(3).map(|t| t.as_slice().to_vec()),
        data: log.data().data.to_vec(),
        is_virtual_forward: false,
    }
}

/// Enrich transaction rows with fields that come from receipts (gas_used, fee_payer).
/// Must be called after both txs and receipts are decoded.
pub fn enrich_txs_from_receipts(txs: &mut [TxRow], receipts: &[ReceiptRow]) {
    use std::collections::HashMap;
    let receipt_map: HashMap<(i64, i32), &ReceiptRow> = receipts
        .iter()
        .map(|r| ((r.block_num, r.tx_idx), r))
        .collect();
    for tx in txs.iter_mut() {
        if let Some(r) = receipt_map.get(&(tx.block_num, tx.idx)) {
            tx.gas_used = Some(r.gas_used);
            tx.fee_payer.clone_from(&r.fee_payer);
        }
    }
}

/// Enrich receipt rows with fields that come from txs (`type`, `fee_token`).
/// Denormalizing these onto receipts lets the API serve receipt lists without
/// joining `receipts` to `txs`. Must be called after both txs and receipts are
/// decoded. Mirror of `enrich_txs_from_receipts`.
pub fn enrich_receipts_from_txs(receipts: &mut [ReceiptRow], txs: &[TxRow]) {
    use std::collections::HashMap;
    let tx_map: HashMap<(i64, i32), &TxRow> =
        txs.iter().map(|t| ((t.block_num, t.idx), t)).collect();
    for receipt in receipts.iter_mut() {
        if let Some(t) = tx_map.get(&(receipt.block_num, receipt.tx_idx)) {
            receipt.tx_type = Some(t.tx_type);
            receipt.fee_token.clone_from(&t.fee_token);
        }
    }
}

pub fn decode_receipt(receipt: &Receipt, block_timestamp: DateTime<Utc>) -> ReceiptRow {
    ReceiptRow {
        block_num: receipt.block_number().unwrap_or(0) as i64,
        block_timestamp,
        tx_idx: receipt.transaction_index().unwrap_or(0) as i32,
        tx_hash: receipt.transaction_hash().as_slice().to_vec(),
        from: receipt.from().as_slice().to_vec(),
        to: receipt.to().map(|a| a.as_slice().to_vec()),
        contract_address: receipt.contract_address().map(|a| a.as_slice().to_vec()),
        gas_used: receipt.gas_used() as i64,
        cumulative_gas_used: receipt.cumulative_gas_used() as i64,
        effective_gas_price: Some(receipt.effective_gas_price().to_string()),
        status: if receipt.status() { Some(1) } else { Some(0) },
        fee_payer: Some(receipt.fee_payer.as_slice().to_vec()),
        // Denormalized from the matching tx by `enrich_receipts_from_txs`.
        tx_type: None,
        fee_token: None,
    }
}

/// Check that `receipts[i]` holds the receipts of `blocks[i]`: one receipt per
/// transaction, in transaction order, each carrying the block's hash and number and its
/// transaction's position, with logs that agree and have strictly increasing indices.
///
/// Blocks and receipts are fetched by block number in separate requests, so they can
/// disagree: the node may switch forks between the two requests, answer them from
/// backends with different views, or not have the receipts. Rows are joined by
/// `(block_num, tx_idx)` only, which would pair a block with another block's receipts.
/// Rows are also keyed by the numeric fields the receipts and logs carry, so those must
/// match the block rather than merely be present.
/// The fetcher restores batch request order using response IDs before this check.
pub fn validate_receipts(blocks: &[Block], receipts: &[Vec<Receipt>]) -> anyhow::Result<()> {
    if blocks.len() != receipts.len() {
        anyhow::bail!(
            "Fetched {} blocks but {} receipt lists",
            blocks.len(),
            receipts.len()
        );
    }

    for (block, block_receipts) in blocks.iter().zip(receipts) {
        let block_num = block.header.number();
        let block_hash = block.header.hash;
        let mut prev_log_index: Option<u64> = None;

        if block_receipts.len() != block.transactions.len() {
            anyhow::bail!(
                "Block {block_num} has {} transactions but {} receipts",
                block.transactions.len(),
                block_receipts.len()
            );
        }

        for (i, (tx_hash, receipt)) in block.transactions.hashes().zip(block_receipts).enumerate() {
            if receipt.block_hash() != Some(block_hash) {
                anyhow::bail!(
                    "Receipt {i} of block {block_num} has block hash {:?}, expected {block_hash}",
                    receipt.block_hash()
                );
            }
            if receipt.transaction_hash() != tx_hash {
                anyhow::bail!(
                    "Receipt {i} of block {block_num} has transaction hash {}, expected {tx_hash}",
                    receipt.transaction_hash()
                );
            }
            if receipt.block_number() != Some(block_num) {
                anyhow::bail!(
                    "Receipt {i} of block {block_num} has block number {:?}, expected {block_num}",
                    receipt.block_number()
                );
            }
            if receipt.transaction_index() != Some(i as u64) {
                anyhow::bail!(
                    "Receipt {i} of block {block_num} has transaction index {:?}, expected {i}",
                    receipt.transaction_index()
                );
            }

            for log in receipt.logs() {
                if log.block_hash != Some(block_hash) {
                    anyhow::bail!(
                        "Log of receipt {i} of block {block_num} has block hash {:?}, expected {block_hash}",
                        log.block_hash
                    );
                }
                if log.block_number != Some(block_num) {
                    anyhow::bail!(
                        "Log of receipt {i} of block {block_num} has block number {:?}, expected {block_num}",
                        log.block_number
                    );
                }
                if log.transaction_hash != Some(tx_hash) {
                    anyhow::bail!(
                        "Log of receipt {i} of block {block_num} has transaction hash {:?}, expected {tx_hash}",
                        log.transaction_hash
                    );
                }
                if log.transaction_index != Some(i as u64) {
                    anyhow::bail!(
                        "Log of receipt {i} of block {block_num} has transaction index {:?}, expected {i}",
                        log.transaction_index
                    );
                }

                // Log indices are block-wide. Require them to strictly increase rather than to be
                // consecutive from zero: an RPC that skips indices must not stall sync, while a
                // duplicate or reordered index is what makes the `ON CONFLICT DO NOTHING` log
                // insert drop a log.
                let Some(log_index) = log.log_index else {
                    anyhow::bail!("Log of receipt {i} of block {block_num} has no log index");
                };
                // Stored as an `i32` `log_idx`, so a larger index would wrap onto another log's key.
                if i32::try_from(log_index).is_err() {
                    anyhow::bail!(
                        "Log of receipt {i} of block {block_num} has log index {log_index}, expected at most {}",
                        i32::MAX
                    );
                }
                if let Some(prev) = prev_log_index
                    && log_index <= prev
                {
                    anyhow::bail!(
                        "Log of receipt {i} of block {block_num} has log index {log_index}, expected more than {prev}"
                    );
                }
                prev_log_index = Some(log_index);
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::{Address, Bloom};
    use serde_json::json;

    fn make_tx(block_num: i64, idx: i32) -> TxRow {
        TxRow {
            block_num,
            idx,
            ..Default::default()
        }
    }

    fn make_receipt(
        block_num: i64,
        tx_idx: i32,
        gas_used: i64,
        fee_payer: Option<Vec<u8>>,
    ) -> ReceiptRow {
        ReceiptRow {
            block_num,
            tx_idx,
            gas_used,
            fee_payer,
            ..Default::default()
        }
    }

    #[test]
    fn decode_block_keeps_sub_second_timestamp_millis() {
        let mut inner =
            alloy::rpc::types::Header::<tempo_alloy::primitives::TempoHeader>::default();
        inner.inner.inner.timestamp = 1_750_000_000;
        inner.inner.timestamp_millis_part = 345;
        let header = tempo_alloy::rpc::TempoHeaderResponse {
            inner,
            timestamp_millis: 1_750_000_000_345,
        };

        let row = decode_block(&Block::empty(header));

        assert_eq!(row.timestamp, timestamp_from_secs(1_750_000_000));
        assert_eq!(row.timestamp_ms, 1_750_000_000_345);
    }

    #[test]
    fn enrich_sets_gas_used_and_fee_payer() {
        let mut txs = vec![make_tx(1, 0), make_tx(1, 1)];
        let receipts = vec![
            make_receipt(1, 0, 21000, Some(vec![0xaa; 20])),
            make_receipt(1, 1, 50000, Some(vec![0xbb; 20])),
        ];

        enrich_txs_from_receipts(&mut txs, &receipts);

        assert_eq!(txs[0].gas_used, Some(21000));
        assert_eq!(txs[0].fee_payer, Some(vec![0xaa; 20]));
        assert_eq!(txs[1].gas_used, Some(50000));
        assert_eq!(txs[1].fee_payer, Some(vec![0xbb; 20]));
    }

    #[test]
    fn enrich_leaves_unmatched_txs_as_none() {
        let mut txs = vec![make_tx(1, 0), make_tx(2, 0)];
        let receipts = vec![make_receipt(1, 0, 21000, None)];

        enrich_txs_from_receipts(&mut txs, &receipts);

        assert_eq!(txs[0].gas_used, Some(21000));
        assert_eq!(txs[1].gas_used, None);
        assert_eq!(txs[1].fee_payer, None);
    }

    #[test]
    fn enrich_empty_receipts_is_noop() {
        let mut txs = vec![make_tx(1, 0)];
        enrich_txs_from_receipts(&mut txs, &[]);
        assert_eq!(txs[0].gas_used, None);
    }

    #[test]
    fn enrich_empty_txs_is_noop() {
        let mut txs: Vec<TxRow> = vec![];
        let receipts = vec![make_receipt(1, 0, 21000, None)];
        enrich_txs_from_receipts(&mut txs, &receipts);
        assert!(txs.is_empty());
    }

    #[test]
    fn enrich_multi_block_batch() {
        let mut txs = vec![make_tx(10, 0), make_tx(10, 1), make_tx(11, 0)];
        let receipts = vec![
            make_receipt(10, 0, 21000, Some(vec![0x01; 20])),
            make_receipt(10, 1, 42000, None),
            make_receipt(11, 0, 63000, Some(vec![0x02; 20])),
        ];

        enrich_txs_from_receipts(&mut txs, &receipts);

        assert_eq!(txs[0].gas_used, Some(21000));
        assert_eq!(txs[0].fee_payer, Some(vec![0x01; 20]));
        assert_eq!(txs[1].gas_used, Some(42000));
        assert_eq!(txs[1].fee_payer, None);
        assert_eq!(txs[2].gas_used, Some(63000));
        assert_eq!(txs[2].fee_payer, Some(vec![0x02; 20]));
    }

    fn make_tx_full(block_num: i64, idx: i32, tx_type: i16, fee_token: Option<Vec<u8>>) -> TxRow {
        TxRow {
            block_num,
            idx,
            tx_type,
            fee_token,
            ..Default::default()
        }
    }

    #[test]
    fn enrich_receipts_sets_type_and_fee_token() {
        let mut receipts = vec![
            make_receipt(1, 0, 21000, None),
            make_receipt(1, 1, 50000, None),
        ];
        let txs = vec![
            make_tx_full(1, 0, 2, Some(vec![0xcc; 20])),
            make_tx_full(1, 1, 4, None),
        ];

        enrich_receipts_from_txs(&mut receipts, &txs);

        assert_eq!(receipts[0].tx_type, Some(2));
        assert_eq!(receipts[0].fee_token, Some(vec![0xcc; 20]));
        assert_eq!(receipts[1].tx_type, Some(4));
        assert_eq!(receipts[1].fee_token, None);
    }

    #[test]
    fn enrich_receipts_leaves_unmatched_as_none() {
        let mut receipts = vec![
            make_receipt(1, 0, 21000, None),
            make_receipt(2, 0, 21000, None),
        ];
        let txs = vec![make_tx_full(1, 0, 2, Some(vec![0xcc; 20]))];

        enrich_receipts_from_txs(&mut receipts, &txs);

        assert_eq!(receipts[0].tx_type, Some(2));
        assert_eq!(receipts[1].tx_type, None);
        assert_eq!(receipts[1].fee_token, None);
    }

    #[test]
    fn enrich_receipts_empty_txs_is_noop() {
        let mut receipts = vec![make_receipt(1, 0, 21000, None)];
        enrich_receipts_from_txs(&mut receipts, &[]);
        assert_eq!(receipts[0].tx_type, None);
        assert_eq!(receipts[0].fee_token, None);
    }

    const BLOCK_A: B256 = B256::repeat_byte(0xaa);
    const BLOCK_B: B256 = B256::repeat_byte(0xbb);
    const TX_1: B256 = B256::repeat_byte(0x11);
    const TX_2: B256 = B256::repeat_byte(0x22);

    /// Block as returned by `eth_getBlockByNumber` with full transactions.
    fn rpc_block(number: u64, hash: B256, tx_hashes: &[B256]) -> Block {
        let header = tempo_alloy::rpc::TempoHeaderResponse {
            inner: alloy::rpc::types::Header::default(),
            timestamp_millis: 0,
        };
        let mut block = serde_json::to_value(Block::empty(header)).unwrap();
        block["number"] = json!(format!("0x{number:x}"));
        block["hash"] = json!(hash);
        block["transactions"] = tx_hashes
            .iter()
            .map(|tx_hash| {
                json!({
                    "type": "0x0",
                    "hash": tx_hash,
                    "nonce": "0x0",
                    "gasPrice": "0x0",
                    "gas": "0x0",
                    "value": "0x0",
                    "input": "0x",
                    "r": "0x0",
                    "s": "0x0",
                    "v": "0x1b",
                    "from": Address::ZERO,
                })
            })
            .collect();
        serde_json::from_value(block).unwrap()
    }

    /// Receipt as returned by `eth_getBlockReceipts`.
    fn rpc_receipt(block_hash: B256, block_num: u64, tx_idx: u64, tx_hash: B256) -> Receipt {
        rpc_receipt_with_logs(block_hash, block_num, tx_idx, tx_hash, &[])
    }

    fn rpc_receipt_with_logs(
        block_hash: B256,
        block_num: u64,
        tx_idx: u64,
        tx_hash: B256,
        log_indices: &[u64],
    ) -> Receipt {
        serde_json::from_value(rpc_receipt_json(
            block_hash,
            block_num,
            tx_idx,
            tx_hash,
            log_indices,
        ))
        .unwrap()
    }

    fn rpc_receipt_json(
        block_hash: B256,
        block_num: u64,
        tx_idx: u64,
        tx_hash: B256,
        log_indices: &[u64],
    ) -> serde_json::Value {
        let logs: Vec<_> = log_indices
            .iter()
            .map(|log_idx| rpc_log(block_hash, block_num, tx_idx, tx_hash, *log_idx))
            .collect();
        json!({
            "type": "0x0",
            "status": "0x1",
            "cumulativeGasUsed": "0x0",
            "logs": logs,
            "logsBloom": Bloom::ZERO,
            "transactionHash": tx_hash,
            "transactionIndex": format!("0x{tx_idx:x}"),
            "blockHash": block_hash,
            "blockNumber": format!("0x{block_num:x}"),
            "gasUsed": "0x0",
            "from": Address::ZERO,
            "to": null,
            "contractAddress": null,
            "feePayer": Address::ZERO,
        })
    }

    fn rpc_log(
        block_hash: B256,
        block_num: u64,
        tx_idx: u64,
        tx_hash: B256,
        log_idx: u64,
    ) -> serde_json::Value {
        json!({
            "address": Address::ZERO,
            "topics": [],
            "data": "0x",
            "blockHash": block_hash,
            "blockNumber": format!("0x{block_num:x}"),
            "transactionHash": tx_hash,
            "transactionIndex": format!("0x{tx_idx:x}"),
            "logIndex": format!("0x{log_idx:x}"),
            "removed": false,
        })
    }

    #[test]
    fn validate_receipts_accepts_matching_receipts() {
        let block = rpc_block(1, BLOCK_A, &[TX_1, TX_2]);
        let receipts = vec![
            rpc_receipt(BLOCK_A, 1, 0, TX_1),
            rpc_receipt(BLOCK_A, 1, 1, TX_2),
        ];
        let empty_block = rpc_block(2, BLOCK_B, &[]);

        validate_receipts(&[block, empty_block], &[receipts, vec![]]).unwrap();
    }

    #[test]
    fn validate_receipts_accepts_gaps_in_log_indices() {
        let block = rpc_block(1, BLOCK_A, &[TX_1, TX_2]);
        let receipts = vec![
            rpc_receipt_with_logs(BLOCK_A, 1, 0, TX_1, &[3, 5]),
            rpc_receipt_with_logs(BLOCK_A, 1, 1, TX_2, &[9]),
        ];

        validate_receipts(&[block], &[receipts]).unwrap();
    }

    #[test]
    fn validate_receipts_rejects_missing_receipts() {
        let block = rpc_block(1, BLOCK_A, &[TX_1, TX_2]);

        let err = validate_receipts(&[block], &[vec![]]).unwrap_err();
        assert_eq!(err.to_string(), "Block 1 has 2 transactions but 0 receipts");
    }

    #[test]
    fn validate_receipts_rejects_receipts_of_another_block() {
        let block = rpc_block(1, BLOCK_A, &[TX_1]);
        let receipts = vec![rpc_receipt(BLOCK_B, 1, 0, TX_1)];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("Receipt 0 of block 1 has block hash Some({BLOCK_B}), expected {BLOCK_A}")
        );
    }

    #[test]
    fn validate_receipts_rejects_reordered_receipts() {
        let block = rpc_block(1, BLOCK_A, &[TX_1, TX_2]);
        let receipts = vec![
            rpc_receipt(BLOCK_A, 1, 0, TX_2),
            rpc_receipt(BLOCK_A, 1, 1, TX_1),
        ];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("Receipt 0 of block 1 has transaction hash {TX_2}, expected {TX_1}")
        );
    }

    #[test]
    fn validate_receipts_rejects_swapped_transaction_index() {
        let block = rpc_block(1, BLOCK_A, &[TX_1, TX_2]);
        let receipts = vec![
            rpc_receipt(BLOCK_A, 1, 1, TX_1),
            rpc_receipt(BLOCK_A, 1, 0, TX_2),
        ];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Receipt 0 of block 1 has transaction index Some(1), expected 0"
        );
    }

    #[test]
    fn validate_receipts_rejects_missing_block_number() {
        let block = rpc_block(1, BLOCK_A, &[TX_1]);
        let mut receipt = rpc_receipt_json(BLOCK_A, 1, 0, TX_1, &[]);
        receipt.as_object_mut().unwrap().remove("blockNumber");
        let receipts = vec![serde_json::from_value(receipt).unwrap()];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Receipt 0 of block 1 has block number None, expected 1"
        );
    }

    #[test]
    fn validate_receipts_rejects_foreign_block_number() {
        let block = rpc_block(1, BLOCK_A, &[TX_1]);
        let receipts = vec![rpc_receipt(BLOCK_A, 2, 0, TX_1)];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Receipt 0 of block 1 has block number Some(2), expected 1"
        );
    }

    #[test]
    fn validate_receipts_rejects_log_with_wrong_block_number() {
        let block = rpc_block(1, BLOCK_A, &[TX_1]);
        let mut receipt = rpc_receipt_json(BLOCK_A, 1, 0, TX_1, &[]);
        receipt["logs"] = json!([rpc_log(BLOCK_A, 2, 0, TX_1, 0)]);
        let receipts = vec![serde_json::from_value(receipt).unwrap()];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Log of receipt 0 of block 1 has block number Some(2), expected 1"
        );
    }

    #[test]
    fn validate_receipts_rejects_log_with_wrong_block_hash() {
        let block = rpc_block(1, BLOCK_A, &[TX_1]);
        let mut receipt = rpc_receipt_json(BLOCK_A, 1, 0, TX_1, &[]);
        receipt["logs"] = json!([rpc_log(BLOCK_B, 1, 0, TX_1, 0)]);
        let receipts = vec![serde_json::from_value(receipt).unwrap()];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "Log of receipt 0 of block 1 has block hash Some({BLOCK_B}), expected {BLOCK_A}"
            )
        );
    }

    #[test]
    fn validate_receipts_rejects_log_with_wrong_transaction_hash() {
        let block = rpc_block(1, BLOCK_A, &[TX_1]);
        let mut receipt = rpc_receipt_json(BLOCK_A, 1, 0, TX_1, &[]);
        receipt["logs"] = json!([rpc_log(BLOCK_A, 1, 0, TX_2, 0)]);
        let receipts = vec![serde_json::from_value(receipt).unwrap()];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "Log of receipt 0 of block 1 has transaction hash Some({TX_2}), expected {TX_1}"
            )
        );
    }

    #[test]
    fn validate_receipts_rejects_log_with_wrong_transaction_index() {
        let block = rpc_block(1, BLOCK_A, &[TX_1]);
        let mut receipt = rpc_receipt_json(BLOCK_A, 1, 0, TX_1, &[]);
        receipt["logs"] = json!([rpc_log(BLOCK_A, 1, 1, TX_1, 0)]);
        let receipts = vec![serde_json::from_value(receipt).unwrap()];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Log of receipt 0 of block 1 has transaction index Some(1), expected 0"
        );
    }

    #[test]
    fn validate_receipts_rejects_duplicate_log_index() {
        let block = rpc_block(1, BLOCK_A, &[TX_1, TX_2]);
        let receipts = vec![
            rpc_receipt_with_logs(BLOCK_A, 1, 0, TX_1, &[0, 1]),
            rpc_receipt_with_logs(BLOCK_A, 1, 1, TX_2, &[1]),
        ];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Log of receipt 1 of block 1 has log index 1, expected more than 1"
        );
    }

    #[test]
    fn validate_receipts_rejects_decreasing_log_index() {
        let block = rpc_block(1, BLOCK_A, &[TX_1]);
        let receipts = vec![rpc_receipt_with_logs(BLOCK_A, 1, 0, TX_1, &[2, 1])];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Log of receipt 0 of block 1 has log index 1, expected more than 2"
        );
    }

    #[test]
    fn validate_receipts_rejects_log_index_beyond_i32() {
        // 2^31 still increases, but would be stored as a negative `log_idx`, and 2^32 would
        // wrap onto log 0.
        let block = rpc_block(1, BLOCK_A, &[TX_1]);
        let receipts = vec![rpc_receipt_with_logs(
            BLOCK_A,
            1,
            0,
            TX_1,
            &[0, i32::MAX as u64, i32::MAX as u64 + 1],
        )];

        let err = validate_receipts(&[block], &[receipts]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Log of receipt 0 of block 1 has log index 2147483648, expected at most 2147483647"
        );
    }

    #[test]
    fn validate_receipts_rejects_length_mismatch() {
        let block = rpc_block(1, BLOCK_A, &[]);

        let err = validate_receipts(&[block], &[]).unwrap_err();
        assert_eq!(err.to_string(), "Fetched 1 blocks but 0 receipt lists");
    }

    /// Block 218 of a local `ghcr.io/tempoxyz/tempo:sha-b6d1615` dev node (T14 active),
    /// holding one configurable-account (TIP-1107) `updateConfig` transaction.
    const CONFIGURABLE_ACCOUNT_BLOCK: &str =
        include_str!("../../tests/fixtures/configurable_account_block.json");
    const CONFIGURABLE_ACCOUNT_RECEIPTS: &str =
        include_str!("../../tests/fixtures/configurable_account_receipts.json");

    #[test]
    fn decodes_configurable_account_block() {
        use alloy::sol_types::SolEvent;
        use tempo_alloy::contracts::precompiles::IConfigurableAccount::ConfigurableAccountConfigUpdated;

        let account: Address = "0x00a786b5dee39362feab935c9b9bcac7d6b36850"
            .parse()
            .unwrap();

        let block: Block = serde_json::from_str(CONFIGURABLE_ACCOUNT_BLOCK).unwrap();
        let receipts: Vec<Receipt> = serde_json::from_str(CONFIGURABLE_ACCOUNT_RECEIPTS).unwrap();
        validate_receipts(
            std::slice::from_ref(&block),
            std::slice::from_ref(&receipts),
        )
        .unwrap();

        let block_row = decode_block(&block);
        assert_eq!(block_row.num, 218);

        let txs = block.transactions.as_transactions().unwrap();
        assert_eq!(txs.len(), 1);
        let TempoTxEnvelope::AA(aa_signed) = txs[0].inner.as_ref() else {
            panic!("expected a Tempo transaction");
        };
        assert!(aa_signed.signature().is_configurable_account());

        let tx = decode_transaction(&txs[0], &block, 0);
        assert_eq!(tx.tx_type, 0x76);
        assert_eq!(tx.from, account.as_slice());
        assert_eq!(tx.signature_type, Some(3));

        let receipt = decode_receipt(&receipts[0], block_row.timestamp);
        assert_eq!(receipt.status, Some(1));
        assert_eq!(receipt.fee_payer, Some(account.to_vec()));

        let logs: Vec<LogRow> = receipts[0]
            .logs()
            .iter()
            .map(|log| decode_log(log, block_row.timestamp))
            .collect();
        let updated = logs
            .iter()
            .find(|log| {
                log.topic0.as_deref()
                    == Some(ConfigurableAccountConfigUpdated::SIGNATURE_HASH.as_slice())
            })
            .expect("ConfigurableAccountConfigUpdated log");
        assert_eq!(updated.topic1, Some(account.into_word().to_vec()));
        assert_eq!(updated.tx_hash, tx.hash);
    }
}
