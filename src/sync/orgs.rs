//! TIP-1180 per-org projection for zone chains.
//!
//! When `[chains.orgs]` is enabled, tidx follows the ZoneIdentity predeploy's
//! events and copies every transaction that names a member of org `n` into the
//! schema `org_<n>` of the chain's own database: whole when a member sent it,
//! otherwise redacted to the logs that name members of `n` (see [`classify`]). Each org gets a login role, `tidx_<slug>_org_<n>_ro`, that can read
//! only its own schema, so a reader connecting as that role can never see
//! another org's rows or the full chain in `public`.
//!
//! Projection runs inside the PostgreSQL transaction that writes each batch,
//! under one advisory lock, so a batch and the identity state it was classified
//! with commit together. Identity state is rebuilt from the stored events in
//! block order whenever a batch adds or replaces events, which keeps it right
//! when backfill writes old blocks after newer ones and when a reorg rewinds
//! them. When an account joins an org, a checkpointed job copies the history
//! already stored for it; rows written after that are projected live.
//!
//! With `[chains.orgs.seal]` (see [`super::org_seal`]) rows are sealed under the zone key before
//! they are stored anywhere, so everything here (classification, identity state, member
//! backfills) works on zone tokens: the stored rows and events name accounts only by zone token,
//! which match as addresses do. Rows copied into an org are opened with the zone key and sealed
//! again under the org's key, and each org's `readers` holds its allowed readers by org token.
//!
//! The ZoneIdentity events tracked here (from tempoxyz/tempo
//! `crates/contracts/src/zones/zone_identity.rs`):
//!
//! - `OrgCreated(uint64 indexed orgId, address admin)`
//! - `OrgAdminUpdated(uint64 indexed orgId, address admin)`
//! - `MemberAdded(address indexed account, uint64 indexed orgId)`
//! - `MemberRemoved(address indexed account, uint64 indexed orgId)`
//! - `ReaderUpdated(uint64 indexed orgId, address indexed reader, bool allowed)`

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use alloy::primitives::{Address, address};
use alloy::sol;
use alloy::sol_types::SolEvent;
use anyhow::{Context, Result};
use tokio::sync::{Mutex, broadcast};
use tokio_postgres::GenericClient;
use tracing::{debug, info, warn};

use crate::config::ChainConfig;
use crate::db::Pool;
use crate::types::{BlockRow, LogRow, ReceiptRow, TxRow};

use super::ch_sink::ClickHouseSink;
use super::sink::SinkSet;
use super::writer;

sol! {
    event OrgCreated(uint64 indexed orgId, address admin);
    event OrgAdminUpdated(uint64 indexed orgId, address admin);
    event MemberAdded(address indexed account, uint64 indexed orgId);
    event MemberRemoved(address indexed account, uint64 indexed orgId);
    event ReaderUpdated(uint64 indexed orgId, address indexed reader, bool allowed);

    // TIP-20
    event Transfer(address indexed from, address indexed to, uint256 amount);
    event TransferWithMemo(address indexed from, address indexed to, uint256 amount, bytes32 indexed memo);

    // ZoneInbox
    event DepositProcessed(
        bytes32 indexed depositHash,
        address indexed sender,
        address indexed to,
        address token,
        uint128 amount,
        bytes32 memo
    );
    event VirtualDepositProcessed(
        address indexed to,
        address indexed originator,
        bytes32 indexed depositHash,
        address token,
        uint128 amount,
        uint8 version,
        bytes4 masterId,
        bytes2 userTag,
        bytes32 memo
    );

    // ZoneOutbox
    event WithdrawalRequested(
        uint64 indexed withdrawalIndex,
        address indexed sender,
        address token,
        address to,
        uint128 amount,
        uint128 fee,
        bytes32 memo,
        uint64 gasLimit,
        uint64 fallbackNonce,
        bytes data,
        bytes revealTo
    );
}

/// ZoneInbox predeploy on every zone.
const ZONE_INBOX: Address = address!("1c00000000000000000000000000000000000001");
/// ZoneOutbox predeploy on every zone.
const ZONE_OUTBOX: Address = address!("1c00000000000000000000000000000000000002");

/// Advisory lock that serializes projection with identity changes, member
/// backfills and reorg rollback within one chain database.
const PROJECTION_LOCK: i64 = 0x7469_6478_5f6f_7267;

/// Blocks copied per member-backfill step (one checkpoint each).
const BACKFILL_CHUNK_BLOCKS: i64 = 100_000;

const BASE_TABLES: [&str; 4] = ["blocks", "txs", "logs", "receipts"];

const IDENTITY_DDL: &str = r"
CREATE SCHEMA IF NOT EXISTS zone_identity;
CREATE TABLE IF NOT EXISTS zone_identity.orgs (
    org_id              BIGINT PRIMARY KEY,
    admin               TEXT NOT NULL,
    created_block       BIGINT,
    admin_updated_block BIGINT
);
CREATE TABLE IF NOT EXISTS zone_identity.members (
    account       TEXT PRIMARY KEY,
    org_id        BIGINT NOT NULL,
    added_block   BIGINT NOT NULL,
    removed_block BIGINT
);
CREATE INDEX IF NOT EXISTS members_org_id ON zone_identity.members (org_id);
CREATE TABLE IF NOT EXISTS zone_identity.readers (
    org_id        BIGINT NOT NULL,
    reader        TEXT NOT NULL,
    allowed       BOOLEAN NOT NULL,
    updated_block BIGINT NOT NULL,
    PRIMARY KEY (org_id, reader)
);
CREATE TABLE IF NOT EXISTS zone_identity.projection_state (
    org_id             BIGINT PRIMARY KEY,
    live_through_block BIGINT
);

-- Refuses (42501) unless ZoneIdentity allows the reader for the org. Tenant-scoped queries call
-- it before switching to the org role, so a reader revoked on chain loses access at once.
CREATE OR REPLACE FUNCTION zone_identity.assert_reader(p_org BIGINT, p_reader TEXT)
RETURNS VOID LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $fn$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM zone_identity.readers
        WHERE org_id = p_org AND reader = lower(p_reader) AND allowed
    ) THEN
        RAISE EXCEPTION 'reader is not allowed for this org' USING ERRCODE = '42501';
    END IF;
END
$fn$;
REVOKE ALL ON FUNCTION zone_identity.assert_reader(BIGINT, TEXT) FROM PUBLIC;

-- tidx bookkeeping, kept out of the schemas readers can see. With sealing, every address here
-- and in zone_identity is a zone token (see org_seal), and readers are checked against
-- org_<n>.readers instead of assert_reader.
CREATE TABLE IF NOT EXISTS public.zone_identity_events (
    block_num BIGINT NOT NULL,
    log_idx   INT NOT NULL,
    kind      TEXT NOT NULL,
    org_id    BIGINT NOT NULL,
    address   TEXT NOT NULL,
    allowed   BOOLEAN,
    PRIMARY KEY (block_num, log_idx)
);
CREATE TABLE IF NOT EXISTS public.zone_org_backfill (
    account      TEXT NOT NULL,
    org_id       BIGINT NOT NULL,
    target_block BIGINT NOT NULL,
    pg_through   BIGINT NOT NULL DEFAULT -1,
    ch_target    BIGINT,
    ch_through   BIGINT NOT NULL DEFAULT -1,
    PRIMARY KEY (account, org_id)
);
";

/// Kind of a ZoneIdentity event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityEventKind {
    OrgCreated,
    OrgAdminUpdated,
    MemberAdded,
    MemberRemoved,
    ReaderUpdated,
}

impl IdentityEventKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::OrgCreated => "org_created",
            Self::OrgAdminUpdated => "org_admin_updated",
            Self::MemberAdded => "member_added",
            Self::MemberRemoved => "member_removed",
            Self::ReaderUpdated => "reader_updated",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "org_created" => Self::OrgCreated,
            "org_admin_updated" => Self::OrgAdminUpdated,
            "member_added" => Self::MemberAdded,
            "member_removed" => Self::MemberRemoved,
            "reader_updated" => Self::ReaderUpdated,
            _ => return None,
        })
    }
}

/// One decoded ZoneIdentity event. `address` is the admin, account or reader
/// the event names, as lowercase 0x hex.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityEvent {
    pub block_num: i64,
    pub log_idx: i32,
    pub kind: IdentityEventKind,
    pub org_id: i64,
    pub address: String,
    pub allowed: Option<bool>,
}

fn word_u64(word: &[u8]) -> Option<i64> {
    if word.len() != 32 || word[..24].iter().any(|b| *b != 0) {
        return None;
    }
    let value = u64::from_be_bytes(word[24..].try_into().ok()?);
    i64::try_from(value).ok()
}

fn word_address(word: &[u8]) -> Option<[u8; 20]> {
    if word.len() != 32 || word[..12].iter().any(|b| *b != 0) {
        return None;
    }
    word[12..].try_into().ok()
}

fn hex_address(address: &[u8]) -> String {
    format!("0x{}", hex::encode(address))
}

fn parse_hex_address(s: &str) -> Option<[u8; 20]> {
    let bytes = hex::decode(s.strip_prefix("0x")?).ok()?;
    bytes.try_into().ok()
}

/// Decode a ZoneIdentity event emitted by `identity`, or None for any other log.
pub fn decode_identity_event(log: &LogRow, identity: &[u8; 20]) -> Option<IdentityEvent> {
    if log.address.as_slice() != identity.as_slice() {
        return None;
    }
    let topic0 = log.topic0.as_deref()?;
    let topic1 = log.topic1.as_deref();
    let topic2 = log.topic2.as_deref();
    let data_word = |i: usize| log.data.get(i * 32..(i + 1) * 32);
    let event = |kind, org_id, address: &[u8], allowed| IdentityEvent {
        block_num: log.block_num,
        log_idx: log.log_idx,
        kind,
        org_id,
        address: hex_address(address),
        allowed,
    };

    if topic0 == OrgCreated::SIGNATURE_HASH.as_slice()
        || topic0 == OrgAdminUpdated::SIGNATURE_HASH.as_slice()
    {
        let kind = if topic0 == OrgCreated::SIGNATURE_HASH.as_slice() {
            IdentityEventKind::OrgCreated
        } else {
            IdentityEventKind::OrgAdminUpdated
        };
        let org_id = word_u64(topic1?)?;
        let admin = word_address(data_word(0)?)?;
        return Some(event(kind, org_id, &admin, None));
    }
    if topic0 == MemberAdded::SIGNATURE_HASH.as_slice()
        || topic0 == MemberRemoved::SIGNATURE_HASH.as_slice()
    {
        let kind = if topic0 == MemberAdded::SIGNATURE_HASH.as_slice() {
            IdentityEventKind::MemberAdded
        } else {
            IdentityEventKind::MemberRemoved
        };
        let account = word_address(topic1?)?;
        let org_id = word_u64(topic2?)?;
        return Some(event(kind, org_id, &account, None));
    }
    if topic0 == ReaderUpdated::SIGNATURE_HASH.as_slice() {
        let org_id = word_u64(topic1?)?;
        let reader = word_address(topic2?)?;
        let allowed = data_word(0)?.iter().any(|b| *b != 0);
        return Some(event(
            IdentityEventKind::ReaderUpdated,
            org_id,
            &reader,
            Some(allowed),
        ));
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrgRecord {
    pub admin: String,
    pub created_block: Option<i64>,
    pub admin_updated_block: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberRecord {
    pub org_id: i64,
    pub added_block: i64,
    pub removed_block: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderRecord {
    pub allowed: bool,
    pub updated_block: i64,
}

/// ZoneIdentity state after applying events in block order: the contents of
/// the `zone_identity` tables.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct IdentityState {
    pub orgs: BTreeMap<i64, OrgRecord>,
    pub members: BTreeMap<String, MemberRecord>,
    pub readers: BTreeMap<(i64, String), ReaderRecord>,
}

impl IdentityState {
    /// Apply `events`, which must be sorted by (block_num, log_idx).
    pub fn from_events(events: &[IdentityEvent]) -> Self {
        let mut state = Self::default();
        for e in events {
            match e.kind {
                IdentityEventKind::OrgCreated => {
                    state.orgs.insert(
                        e.org_id,
                        OrgRecord {
                            admin: e.address.clone(),
                            created_block: Some(e.block_num),
                            admin_updated_block: None,
                        },
                    );
                }
                IdentityEventKind::OrgAdminUpdated => {
                    let org = state.orgs.entry(e.org_id).or_insert_with(|| OrgRecord {
                        admin: e.address.clone(),
                        created_block: None,
                        admin_updated_block: None,
                    });
                    org.admin.clone_from(&e.address);
                    org.admin_updated_block = Some(e.block_num);
                }
                IdentityEventKind::MemberAdded => {
                    state.members.insert(
                        e.address.clone(),
                        MemberRecord {
                            org_id: e.org_id,
                            added_block: e.block_num,
                            removed_block: None,
                        },
                    );
                }
                IdentityEventKind::MemberRemoved => {
                    if let Some(member) = state.members.get_mut(&e.address)
                        && member.org_id == e.org_id
                        && member.removed_block.is_none()
                    {
                        member.removed_block = Some(e.block_num);
                    }
                }
                IdentityEventKind::ReaderUpdated => {
                    state.readers.insert(
                        (e.org_id, e.address.clone()),
                        ReaderRecord {
                            allowed: e.allowed.unwrap_or(false),
                            updated_block: e.block_num,
                        },
                    );
                }
            }
        }
        state
    }

    /// Every org id the state names, which each get a schema.
    pub fn org_ids(&self) -> BTreeSet<i64> {
        self.orgs
            .keys()
            .copied()
            .chain(self.members.values().map(|m| m.org_id))
            .collect()
    }
}

/// Org membership of accounts: org id and the block the account was removed at.
pub type Membership = HashMap<[u8; 20], (i64, Option<i64>)>;

/// Accounts a log names as parties: TIP-20 Transfer and TransferWithMemo
/// senders and recipients, ZoneInbox deposit recipients and ZoneOutbox
/// withdrawal senders.
pub fn log_parties(log: &LogRow) -> Vec<[u8; 20]> {
    let Some(topic0) = log.topic0.as_deref() else {
        return Vec::new();
    };
    let topic = |t: &Option<Vec<u8>>| t.as_deref().and_then(word_address);
    let mut parties = Vec::new();
    if topic0 == Transfer::SIGNATURE_HASH.as_slice()
        || topic0 == TransferWithMemo::SIGNATURE_HASH.as_slice()
    {
        parties.extend(topic(&log.topic1));
        parties.extend(topic(&log.topic2));
    } else if log.address.as_slice() == ZONE_INBOX.as_slice() {
        if topic0 == DepositProcessed::SIGNATURE_HASH.as_slice() {
            parties.extend(topic(&log.topic3));
        } else if topic0 == VirtualDepositProcessed::SIGNATURE_HASH.as_slice() {
            parties.extend(topic(&log.topic1));
        }
    } else if log.address.as_slice() == ZONE_OUTBOX.as_slice()
        && topic0 == WithdrawalRequested::SIGNATURE_HASH.as_slice()
    {
        parties.extend(topic(&log.topic2));
    }
    parties
}

/// Parties of each transaction in a batch, keyed by (block_num, tx_idx).
fn batch_parties(txs: &[TxRow], logs: &[LogRow]) -> HashMap<(i64, i32), Vec<[u8; 20]>> {
    let mut parties: HashMap<(i64, i32), Vec<[u8; 20]>> = HashMap::new();
    for tx in txs {
        let entry = parties.entry((tx.block_num, tx.idx)).or_default();
        entry.extend(<[u8; 20]>::try_from(tx.from.as_slice()).ok());
        entry.extend(
            tx.to
                .as_deref()
                .and_then(|to| <[u8; 20]>::try_from(to).ok()),
        );
    }
    for log in logs {
        let found = log_parties(log);
        if !found.is_empty() {
            parties
                .entry((log.block_num, log.tx_idx))
                .or_default()
                .extend(found);
        }
    }
    parties
}

/// Rows copied into one org.
#[derive(Debug, Default, Clone)]
pub struct OrgRows {
    pub blocks: Vec<BlockRow>,
    pub txs: Vec<TxRow>,
    pub logs: Vec<LogRow>,
    pub receipts: Vec<ReceiptRow>,
    /// (block_num, tx_idx) of the transactions copied whole: sent by a member.
    /// A whole copy replaces a redacted copy already stored.
    pub whole: BTreeSet<(i64, i32)>,
}

/// A batch split by org. Rows naming no member are in no org.
#[derive(Debug, Default, Clone)]
pub struct OrgBatch {
    pub orgs: BTreeMap<i64, OrgRows>,
}

impl OrgBatch {
    pub fn is_empty(&self) -> bool {
        self.orgs.is_empty()
    }
}

/// Org of `account` at `block`: a member never removed, or removed after it.
fn org_at(membership: &Membership, account: &[u8], block: i64) -> Option<i64> {
    let account: [u8; 20] = account.try_into().ok()?;
    let (org_id, removed) = membership.get(&account)?;
    removed
        .is_none_or(|removed| block < removed)
        .then_some(*org_id)
}

/// A transaction row as an org that is only a counterparty sees it: who sent
/// it to whom, and nothing that could carry other parties' data (calldata,
/// sub-calls, nonce, fee payer, gas).
pub fn redact_tx(tx: &TxRow, keep_value: bool) -> TxRow {
    TxRow {
        block_num: tx.block_num,
        block_timestamp: tx.block_timestamp,
        idx: tx.idx,
        hash: tx.hash.clone(),
        tx_type: tx.tx_type,
        from: tx.from.clone(),
        to: tx.to.clone(),
        value: if keep_value {
            tx.value.clone()
        } else {
            "0".to_string()
        },
        input: Vec::new(),
        gas_limit: 0,
        max_fee_per_gas: "0".to_string(),
        max_priority_fee_per_gas: "0".to_string(),
        gas_used: None,
        nonce_key: vec![0; 32],
        nonce: 0,
        fee_token: None,
        fee_payer: None,
        calls: None,
        call_count: 1,
        valid_before: None,
        valid_after: None,
        signature_type: None,
    }
}

/// A receipt row as a counterparty org sees it: only its status.
pub fn redact_receipt(receipt: &ReceiptRow) -> ReceiptRow {
    ReceiptRow {
        block_num: receipt.block_num,
        block_timestamp: receipt.block_timestamp,
        tx_idx: receipt.tx_idx,
        tx_hash: receipt.tx_hash.clone(),
        from: receipt.from.clone(),
        to: receipt.to.clone(),
        contract_address: None,
        gas_used: 0,
        cumulative_gas_used: 0,
        effective_gas_price: None,
        status: receipt.status,
        fee_payer: None,
        tx_type: receipt.tx_type,
        fee_token: None,
    }
}

/// A member's own receipt. Cumulative gas would reveal the gas of the
/// block's earlier transactions, so it counts only this one.
fn own_receipt(receipt: &ReceiptRow) -> ReceiptRow {
    ReceiptRow {
        cumulative_gas_used: receipt.gas_used,
        ..receipt.clone()
    }
}

/// A block row in an org schema: number, hashes and time only, nothing about
/// zone-wide activity (gas used, proposer, miner, extra data).
pub fn neutral_block(block: &BlockRow) -> BlockRow {
    BlockRow {
        num: block.num,
        hash: block.hash.clone(),
        parent_hash: block.parent_hash.clone(),
        timestamp: block.timestamp,
        timestamp_ms: block.timestamp_ms,
        gas_limit: 0,
        gas_used: 0,
        miner: vec![0; 20],
        extra_data: None,
        consensus_proposer: None,
    }
}

/// Split a batch by org.
///
/// A transaction sent by a member of org `n` (at its block) is the org's own: it
/// is copied into `n` whole, with its receipt and all its logs. A transaction
/// that names a member of `n` only as its recipient or in its logs is copied
/// redacted ([`redact_tx`], [`redact_receipt`]) with only the logs that name a
/// member of `n`, so a transaction serving several orgs (such as a batch of
/// deposits) shows each org only its own part. Blocks are copied neutralized
/// ([`neutral_block`]) when they hold a projected transaction. A transaction
/// naming no member goes nowhere.
pub fn classify(
    blocks: &[BlockRow],
    txs: &[TxRow],
    logs: &[LogRow],
    receipts: &[ReceiptRow],
    membership: &Membership,
) -> OrgBatch {
    let mut batch = OrgBatch::default();
    if membership.is_empty() {
        return batch;
    }
    // Orgs each log names, and the transactions' log-derived orgs.
    let log_orgs: Vec<BTreeSet<i64>> = logs
        .iter()
        .map(|log| {
            log_parties(log)
                .iter()
                .filter_map(|party| org_at(membership, party, log.block_num))
                .collect()
        })
        .collect();
    let mut tx_log_orgs: HashMap<(i64, i32), BTreeSet<i64>> = HashMap::new();
    for (log, orgs) in logs.iter().zip(&log_orgs) {
        if !orgs.is_empty() {
            tx_log_orgs
                .entry((log.block_num, log.tx_idx))
                .or_default()
                .extend(orgs);
        }
    }

    // (org, whole) for each projected transaction.
    let mut tx_orgs: HashMap<(i64, i32), BTreeMap<i64, bool>> = HashMap::new();
    for tx in txs {
        let key = (tx.block_num, tx.idx);
        let mut orgs = BTreeMap::new();
        for org in tx_log_orgs.get(&key).into_iter().flatten() {
            orgs.insert(*org, false);
        }
        let to_org = tx
            .to
            .as_deref()
            .and_then(|to| org_at(membership, to, tx.block_num));
        if let Some(org) = to_org {
            orgs.entry(org).or_insert(false);
        }
        if let Some(org) = org_at(membership, &tx.from, tx.block_num) {
            orgs.insert(org, true);
        }
        for (org, whole) in &orgs {
            let rows = batch.orgs.entry(*org).or_default();
            if *whole {
                rows.whole.insert(key);
                rows.txs.push(tx.clone());
            } else {
                rows.txs.push(redact_tx(tx, to_org == Some(*org)));
            }
        }
        if !orgs.is_empty() {
            tx_orgs.insert(key, orgs);
        }
    }
    if tx_orgs.is_empty() {
        return OrgBatch::default();
    }

    for (log, orgs_named) in logs.iter().zip(&log_orgs) {
        let Some(orgs) = tx_orgs.get(&(log.block_num, log.tx_idx)) else {
            continue;
        };
        for (org, whole) in orgs {
            if *whole || orgs_named.contains(org) {
                batch.orgs.entry(*org).or_default().logs.push(log.clone());
            }
        }
    }
    for receipt in receipts {
        let Some(orgs) = tx_orgs.get(&(receipt.block_num, receipt.tx_idx)) else {
            continue;
        };
        for (org, whole) in orgs {
            let row = if *whole {
                own_receipt(receipt)
            } else {
                redact_receipt(receipt)
            };
            batch.orgs.entry(*org).or_default().receipts.push(row);
        }
    }
    let mut block_orgs: HashMap<i64, BTreeSet<i64>> = HashMap::new();
    for (key, orgs) in &tx_orgs {
        block_orgs
            .entry(key.0)
            .or_default()
            .extend(orgs.keys().copied());
    }
    for block in blocks {
        for org in block_orgs.get(&block.num).into_iter().flatten() {
            batch
                .orgs
                .entry(*org)
                .or_default()
                .blocks
                .push(neutral_block(block));
        }
    }
    batch
}

/// Membership of the given accounts, read from `zone_identity.members`.
async fn load_membership<C: GenericClient + Sync>(
    client: &C,
    accounts: impl Iterator<Item = [u8; 20]>,
) -> Result<Membership> {
    let accounts: Vec<String> = accounts
        .collect::<HashSet<_>>()
        .into_iter()
        .map(|a| hex_address(&a))
        .collect();
    if accounts.is_empty() {
        return Ok(Membership::new());
    }
    let rows = client
        .query(
            "SELECT account, org_id, removed_block FROM zone_identity.members \
             WHERE account = ANY($1::text[])",
            &[&accounts],
        )
        .await
        .context("load org membership")?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            let account: String = row.get(0);
            Some((parse_hex_address(&account)?, (row.get(1), row.get(2))))
        })
        .collect())
}

/// The zone's own events that carry a member's address, for sealing: deposit recipients,
/// withdrawal senders and membership changes.
/// The address-carrying events sealed whatever `events` configures (topic0, address topics,
/// address data words): every party [`log_parties`] names (transfer parties, deposit recipients,
/// withdrawal senders) and every address ZoneIdentity names (org admins, members, readers), so
/// identity state is kept, and orgs are classified, by zone token.
fn zone_address_events() -> Vec<([u8; 32], Vec<usize>, Vec<usize>)> {
    vec![
        (Transfer::SIGNATURE_HASH.0, vec![1, 2], vec![]),
        (TransferWithMemo::SIGNATURE_HASH.0, vec![1, 2], vec![]),
        (DepositProcessed::SIGNATURE_HASH.0, vec![3], vec![]),
        (VirtualDepositProcessed::SIGNATURE_HASH.0, vec![1], vec![]),
        (WithdrawalRequested::SIGNATURE_HASH.0, vec![2], vec![]),
        (OrgCreated::SIGNATURE_HASH.0, vec![], vec![0]),
        (OrgAdminUpdated::SIGNATURE_HASH.0, vec![], vec![0]),
        (MemberAdded::SIGNATURE_HASH.0, vec![1], vec![]),
        (MemberRemoved::SIGNATURE_HASH.0, vec![1], vec![]),
        (ReaderUpdated::SIGNATURE_HASH.0, vec![2], vec![]),
    ]
}

/// `sealer` with the zone's own address-carrying events added to its rules.
fn with_zone_events(mut sealer: super::org_seal::OrgSealer) -> super::org_seal::OrgSealer {
    for (topic0, topics, data_words) in zone_address_events() {
        sealer.add_event(topic0, &topics, &data_words);
    }
    sealer
}

/// An org's allowed readers, as tokens under the org's key, and the check tenant queries run
/// inside the org's own session (`[chains.orgs.seal]`).
fn readers_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.readers (token BYTEA PRIMARY KEY);
         CREATE OR REPLACE FUNCTION {schema}.assert_reader(p_token BYTEA)
         RETURNS VOID LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp
         AS $fn$
         BEGIN
             IF NOT EXISTS (SELECT 1 FROM {schema}.readers WHERE token = p_token) THEN
                 RAISE EXCEPTION 'reader is not allowed for this org' USING ERRCODE = '42501';
             END IF;
         END
         $fn$;
"
    )
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Projects a zone chain's rows into per-org schemas (and, optionally,
/// per-org ClickHouse databases).
pub struct OrgProjector {
    chain_name: String,
    slug: String,
    identity: [u8; 20],
    /// The chain's ClickHouse sink, when orgs are projected to ClickHouse too.
    clickhouse: Option<ClickHouseSink>,
    /// Orgs whose ClickHouse database and user this process has provisioned.
    clickhouse_ready: Mutex<HashSet<i64>>,
    /// Seals account addresses in org copies (`[chains.orgs.seal]`).
    sealer: Option<super::org_seal::OrgSealer>,
    /// The role tidx serves queries as (`postgres.api_url`'s user), granted SET on each org
    /// role; `CURRENT_USER` when the chain has no separate API role.
    serve_role: Option<String>,
}

impl OrgProjector {
    /// The projector for `chain` when `[chains.orgs]` is enabled. Pass the
    /// chain's ClickHouse sink to also project into ClickHouse
    /// (`orgs.clickhouse = true`).
    pub fn new(chain: &ChainConfig, clickhouse: Option<ClickHouseSink>) -> Result<Option<Self>> {
        let Some(orgs) = chain.orgs_enabled() else {
            return Ok(None);
        };
        anyhow::ensure!(
            !chain.name.is_empty()
                && chain
                    .name
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'),
            "chain '{}': [chains.orgs] needs a chain name of lowercase letters, digits and '-'",
            chain.name
        );
        let projector = Self {
            chain_name: chain.name.clone(),
            slug: chain.slug(),
            identity: orgs.identity_address_bytes()?,
            clickhouse: if orgs.clickhouse { clickhouse } else { None },
            clickhouse_ready: Mutex::new(HashSet::new()),
            sealer: orgs
                .seal
                .as_ref()
                .map(|seal| {
                    super::org_seal::OrgSealer::new(seal, &chain.name).map(with_zone_events)
                })
                .transpose()?,
            // Missing or unparsable postgres settings fail elsewhere; here they mean no API role.
            serve_role: chain.api_pg_role().ok().flatten(),
        };
        anyhow::ensure!(
            projector.org_role(i64::MAX).len() <= 63,
            "chain '{}': name too long for org role names",
            chain.name
        );
        Ok(Some(projector))
    }

    /// The projector for `chain` when `[chains.orgs]` is enabled, projecting
    /// into ClickHouse through the ClickHouse sink of `sinks` when
    /// `orgs.clickhouse = true`.
    pub fn from_sinks(chain: &ChainConfig, sinks: &SinkSet) -> Result<Option<Self>> {
        let wants_clickhouse = chain.orgs_enabled().is_some_and(|orgs| orgs.clickhouse);
        if wants_clickhouse && !sinks.has_clickhouse() {
            anyhow::bail!(
                "chain '{}': orgs.clickhouse = true but the ClickHouse sink is not active",
                chain.name
            );
        }
        Self::new(chain, sinks.clickhouse().cloned())
    }

    /// Whether orgs are also projected into ClickHouse.
    pub fn has_clickhouse(&self) -> bool {
        self.clickhouse.is_some()
    }

    /// Seals the full-zone and org copies with `sealer` instead of what `[chains.orgs.seal]`
    /// configures.
    pub fn with_sealer(mut self, sealer: super::org_seal::OrgSealer) -> Self {
        self.sealer = Some(with_zone_events(sealer));
        self
    }

    /// Whether rows are sealed (`[chains.orgs.seal]`).
    pub fn sealed(&self) -> bool {
        self.sealer.is_some()
    }

    /// Forgets every token this process made, after a write that may have lost book entries.
    pub fn forget_tokens(&self) {
        if let Some(sealer) = &self.sealer {
            sealer.forget();
        }
    }

    /// The rows as the full-zone copy stores them: with `[chains.orgs.seal]`, every address in a
    /// sealed slot replaced by its zone token, after the new tokens' sealed addresses are stored
    /// in `public.address_vault`. None without sealing (store the rows as they are).
    pub(crate) async fn seal_zone_rows(
        &self,
        pool: &Pool,
        txs: &[TxRow],
        logs: &[LogRow],
        receipts: &[ReceiptRow],
    ) -> Result<Option<(Vec<TxRow>, Vec<LogRow>, Vec<ReceiptRow>)>> {
        let Some(sealer) = &self.sealer else {
            return Ok(None);
        };
        let (mut txs, mut logs, mut receipts) = (txs.to_vec(), logs.to_vec(), receipts.to_vec());
        let entries = sealer
            .seal_zone(&mut txs, &mut logs, &mut receipts)
            .await
            .context("seal full-zone rows")?;
        if !entries.is_empty() {
            let written = async {
                let conn = pool.get().await?;
                super::org_seal::write_vault(&**conn, &entries).await
            }
            .await;
            if let Err(e) = written {
                sealer.forget();
                return Err(e);
            }
        }
        Ok(Some((txs, logs, receipts)))
    }

    /// PostgreSQL schema holding org `org_id`'s rows.
    pub fn org_schema(org_id: i64) -> String {
        format!("org_{org_id}")
    }

    /// Read-only role of org `org_id` (PostgreSQL role and ClickHouse user).
    pub fn org_role(&self, org_id: i64) -> String {
        format!("tidx_{}_org_{org_id}_ro", self.slug)
    }

    /// Read-only role of the `zone_identity` schema.
    pub fn identity_role(&self) -> String {
        format!("tidx_{}_identity_ro", self.slug)
    }

    /// Client certificate CN that maps to org `org_id`'s role.
    pub fn org_cert_cn(&self, org_id: i64) -> String {
        format!("org-{org_id}.{}", self.chain_name)
    }

    /// ClickHouse database holding org `org_id`'s rows.
    pub fn org_clickhouse_database(&self, org_id: i64) -> Option<String> {
        self.clickhouse
            .as_ref()
            .map(|ch| format!("{}_org_{org_id}", ch.database()))
    }

    /// Create the identity schema and role, import identity events already
    /// stored, and provision every known org. Idempotent; run at startup.
    pub async fn init(&self, pool: &Pool) -> Result<()> {
        let mut conn = pool.get().await?;
        conn.batch_execute(IDENTITY_DDL)
            .await
            .context("create zone_identity schema")?;
        if self.sealer.is_some() {
            conn.batch_execute(super::org_seal::VAULT_DDL)
                .await
                .context("create public.address_vault")?;
        }
        conn.batch_execute(&self.identity_role_sql())
            .await
            .context("provision zone_identity reader role")?;

        let archived = match &self.clickhouse {
            Some(ch) => ch.logs_for_address(&self.identity).await?,
            None => Vec::new(),
        };

        let tx = conn.transaction().await?;
        lock(&tx).await?;
        let identity = self.identity.to_vec();
        let stored = tx
            .query(
                "SELECT block_num, log_idx, address, topic0, topic1, topic2, topic3, data \
                 FROM logs WHERE address = $1",
                &[&identity],
            )
            .await
            .context("read stored identity events")?;
        let mut events: Vec<IdentityEvent> = archived
            .iter()
            .filter_map(|log| decode_identity_event(log, &self.identity))
            .collect();
        events.extend(stored.iter().filter_map(|row| {
            let log = LogRow {
                block_num: row.get(0),
                log_idx: row.get(1),
                address: row.get(2),
                topic0: row.get(3),
                topic1: row.get(4),
                topic2: row.get(5),
                topic3: row.get(6),
                data: row.get(7),
                ..LogRow::default()
            };
            decode_identity_event(&log, &self.identity)
        }));
        insert_events(&tx, &events, false).await?;
        let state = self.apply_identity_state(&tx).await?;
        for org_id in state.org_ids() {
            self.provision_org_pg(&*tx, org_id).await?;
        }
        tx.commit().await?;

        for org_id in state.org_ids() {
            if self.clickhouse.is_some() {
                self.ensure_clickhouse_org(org_id).await?;
            }
        }
        info!(
            chain = %self.chain_name,
            orgs = state.orgs.len(),
            members = state.members.len(),
            clickhouse = self.has_clickhouse(),
            "Org projection ready"
        );
        Ok(())
    }

    fn identity_role_sql(&self) -> String {
        let role = quote_ident(&self.identity_role());
        format!(
            "{create}
             ALTER ROLE {role} SET search_path = zone_identity;
             GRANT USAGE ON SCHEMA zone_identity TO {role};
             GRANT SELECT ON ALL TABLES IN SCHEMA zone_identity TO {role};
             ALTER DEFAULT PRIVILEGES IN SCHEMA zone_identity GRANT SELECT ON TABLES TO {role};",
            create = create_role_sql(&self.identity_role()),
        )
    }

    /// Create org `org_id`'s schema, tables and read-only role. Idempotent;
    /// also adds columns that later tidx migrations added to `public`.
    async fn provision_org_pg<C: GenericClient + Sync>(
        &self,
        client: &C,
        org_id: i64,
    ) -> Result<()> {
        let schema = Self::org_schema(org_id);
        let role_name = self.org_role(org_id);
        let role = quote_ident(&role_name);
        let mut sql = format!("CREATE SCHEMA IF NOT EXISTS {schema};\n");
        for table in BASE_TABLES {
            sql.push_str(&format!(
                "CREATE TABLE IF NOT EXISTS {schema}.{table} (LIKE public.{table} \
                 INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES);\n"
            ));
        }
        client
            .batch_execute(&sql)
            .await
            .with_context(|| format!("create schema {schema}"))?;

        // Columns later migrations added to public tables.
        let missing = client
            .query(
                "SELECT c.relname::text, quote_ident(a.attname), \
                        format_type(a.atttypid, a.atttypmod), pg_get_expr(d.adbin, d.adrelid), \
                        a.attnotnull \
                 FROM pg_attribute a \
                 JOIN pg_class c ON c.oid = a.attrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
                 WHERE n.nspname = 'public' AND c.relname = ANY($1::text[]) \
                   AND a.attnum > 0 AND NOT a.attisdropped \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM information_schema.columns ic \
                       WHERE ic.table_schema = $2 AND ic.table_name = c.relname \
                         AND ic.column_name = a.attname)",
                &[&BASE_TABLES.to_vec(), &schema],
            )
            .await?;
        let mut sql = String::new();
        for row in &missing {
            let table: String = row.get(0);
            let column: String = row.get(1);
            let ty: String = row.get(2);
            let default: Option<String> = row.get(3);
            let not_null: bool = row.get(4);
            sql.push_str(&format!(
                "ALTER TABLE {schema}.{table} ADD COLUMN IF NOT EXISTS {column} {ty}"
            ));
            if let Some(default) = default {
                sql.push_str(&format!(" DEFAULT {default}"));
                if not_null {
                    sql.push_str(" NOT NULL");
                }
            }
            sql.push_str(";\n");
        }

        sql.push_str(&super::org_seal::book_ddl(&schema));
        if self.sealer.is_some() {
            sql.push_str(&readers_ddl(&schema));
        }
        sql.push_str(&create_role_sql(&role_name));
        // The serving role may switch to the org role but never inherits it, so it reads an
        // org's schema only inside a request confined to that org (PostgreSQL 16+).
        let grantee = self
            .serve_role
            .as_deref()
            .map_or_else(|| "CURRENT_USER".to_owned(), quote_ident);
        sql.push_str(&format!(
            "GRANT {role} TO {grantee} WITH INHERIT FALSE, SET TRUE;
             GRANT USAGE ON SCHEMA zone_identity TO {grantee};
             GRANT EXECUTE ON FUNCTION zone_identity.assert_reader(BIGINT, TEXT) TO {grantee};
"
        ));
        sql.push_str(&format!(
            "ALTER ROLE {role} SET search_path = {schema};
             GRANT USAGE ON SCHEMA {schema} TO {role};
             GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role};
             ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT SELECT ON TABLES TO {role};
             INSERT INTO zone_identity.projection_state (org_id) VALUES ({org_id})
                 ON CONFLICT (org_id) DO NOTHING;"
        ));
        client
            .batch_execute(&sql)
            .await
            .with_context(|| format!("provision role {role_name}"))?;
        debug!(org_id, schema = %schema, role = %role_name, "Org schema provisioned");
        Ok(())
    }

    /// Rebuild the `zone_identity` tables from the stored events, provision
    /// orgs that have no schema yet, and queue a history backfill for every
    /// account that joined an org. Returns the new state.
    async fn apply_identity_state(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> Result<IdentityState> {
        let rows = tx
            .query(
                "SELECT block_num, log_idx, kind, org_id, address, allowed \
                 FROM zone_identity_events ORDER BY block_num, log_idx",
                &[],
            )
            .await?;
        let events: Vec<IdentityEvent> = rows
            .iter()
            .filter_map(|row| {
                Some(IdentityEvent {
                    block_num: row.get(0),
                    log_idx: row.get(1),
                    kind: IdentityEventKind::parse(row.get(2))?,
                    org_id: row.get(3),
                    address: row.get(4),
                    allowed: row.get(5),
                })
            })
            .collect();
        let state = IdentityState::from_events(&events);

        let old_members: HashMap<String, i64> = tx
            .query("SELECT account, org_id FROM zone_identity.members", &[])
            .await?
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();

        let org_ids: Vec<i64> = state.orgs.keys().copied().collect();
        let admins: Vec<&str> = state.orgs.values().map(|o| o.admin.as_str()).collect();
        let created: Vec<Option<i64>> = state.orgs.values().map(|o| o.created_block).collect();
        let admin_updated: Vec<Option<i64>> =
            state.orgs.values().map(|o| o.admin_updated_block).collect();
        let accounts: Vec<&str> = state.members.keys().map(String::as_str).collect();
        let member_orgs: Vec<i64> = state.members.values().map(|m| m.org_id).collect();
        let added: Vec<i64> = state.members.values().map(|m| m.added_block).collect();
        let removed: Vec<Option<i64>> = state.members.values().map(|m| m.removed_block).collect();
        let reader_orgs: Vec<i64> = state.readers.keys().map(|(org, _)| *org).collect();
        let readers: Vec<&str> = state.readers.keys().map(|(_, r)| r.as_str()).collect();
        let allowed: Vec<bool> = state.readers.values().map(|r| r.allowed).collect();
        let updated: Vec<i64> = state.readers.values().map(|r| r.updated_block).collect();
        tx.batch_execute(
            "DELETE FROM zone_identity.orgs; DELETE FROM zone_identity.members; \
             DELETE FROM zone_identity.readers;",
        )
        .await?;
        tx.execute(
            "INSERT INTO zone_identity.orgs (org_id, admin, created_block, admin_updated_block) \
             SELECT * FROM unnest($1::int8[], $2::text[], $3::int8[], $4::int8[])",
            &[&org_ids, &admins, &created, &admin_updated],
        )
        .await?;
        tx.execute(
            "INSERT INTO zone_identity.members (account, org_id, added_block, removed_block) \
             SELECT * FROM unnest($1::text[], $2::int8[], $3::int8[], $4::int8[])",
            &[&accounts, &member_orgs, &added, &removed],
        )
        .await?;
        tx.execute(
            "INSERT INTO zone_identity.readers (org_id, reader, allowed, updated_block) \
             SELECT * FROM unnest($1::int8[], $2::text[], $3::bool[], $4::int8[])",
            &[&reader_orgs, &readers, &allowed, &updated],
        )
        .await?;

        let existing: HashSet<String> = tx
            .query(
                "SELECT nspname::text FROM pg_namespace WHERE nspname ~ '^org_[0-9]+$'",
                &[],
            )
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        for org_id in state.org_ids() {
            if !existing.contains(&Self::org_schema(org_id)) {
                self.provision_org_pg(tx, org_id).await?;
                info!(chain = %self.chain_name, org_id, "Org provisioned");
            }
        }
        let schema_orgs: BTreeSet<i64> = existing
            .iter()
            .filter_map(|s| s.strip_prefix("org_")?.parse().ok())
            .chain(state.org_ids())
            .collect();
        self.sync_org_readers(tx, &state, &schema_orgs).await?;

        // An account joining an org (or moving to it after a reorg) needs
        // the history already stored for it copied in.
        let (job_accounts, job_orgs): (Vec<String>, Vec<i64>) = state
            .members
            .iter()
            .filter(|(account, m)| old_members.get(*account) != Some(&m.org_id))
            .map(|(account, m)| (account.clone(), m.org_id))
            .unzip();
        if !job_accounts.is_empty() {
            tx.execute(
                "INSERT INTO zone_org_backfill (account, org_id, target_block) \
                 SELECT a, o, (SELECT COALESCE(max(num), 0) FROM blocks) \
                 FROM unnest($1::text[], $2::int8[]) AS j(a, o) \
                 ON CONFLICT (account, org_id) DO UPDATE \
                 SET target_block = GREATEST(zone_org_backfill.target_block, EXCLUDED.target_block)",
                &[&job_accounts, &job_orgs],
            )
            .await?;
            info!(
                chain = %self.chain_name,
                accounts = job_accounts.len(),
                "Queued org member history backfill"
            );
        }
        tx.execute(
            "DELETE FROM zone_org_backfill b WHERE NOT EXISTS ( \
                 SELECT 1 FROM zone_identity.members m \
                 WHERE m.account = b.account AND m.org_id = b.org_id)",
            &[],
        )
        .await?;
        Ok(state)
    }

    /// With sealing, rewrites each org's `readers` table: the tokens, under the org's key, of the
    /// readers ZoneIdentity allows for it now. Identity state holds zone tokens, which are opened
    /// with the zone key first. Runs in the transaction that changed identity state, so a revoked
    /// reader is refused from the next query on.
    async fn sync_org_readers(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        state: &IdentityState,
        orgs: &BTreeSet<i64>,
    ) -> Result<()> {
        let Some(sealer) = &self.sealer else {
            return Ok(());
        };
        let mut allowed: BTreeMap<i64, Vec<[u8; 20]>> =
            orgs.iter().map(|org| (*org, Vec::new())).collect();
        for ((org, reader), record) in &state.readers {
            if record.allowed
                && let Some(token) = parse_hex_address(reader)
            {
                allowed.entry(*org).or_default().push(token);
            }
        }
        let zone_tokens: Vec<[u8; 20]> = allowed.values().flatten().copied().collect();
        let opened = sealer.open_zone(tx, &zone_tokens).await?;
        for (org_id, readers) in allowed {
            let schema = Self::org_schema(org_id);
            let addresses: Vec<[u8; 20]> = readers
                .iter()
                .filter_map(|token| {
                    let address = opened.get(token).copied();
                    if address.is_none() {
                        warn!(chain = %self.chain_name, org_id, "Reader not in the address vault; it stays refused");
                    }
                    address
                })
                .collect();
            let (tokens, entries) = sealer.tokens(&sealer.key(org_id), &addresses).await?;
            super::org_seal::write_book(tx, &schema, &entries).await?;
            let tokens: Vec<Vec<u8>> = addresses
                .iter()
                .filter_map(|a| tokens.get(a))
                .map(|t| t.to_vec())
                .collect();
            tx.batch_execute(&format!(
                "CREATE TABLE IF NOT EXISTS {schema}.readers (token BYTEA PRIMARY KEY); \
                 DELETE FROM {schema}.readers;"
            ))
            .await?;
            tx.execute(
                &format!(
                    "INSERT INTO {schema}.readers (token) SELECT DISTINCT unnest($1::bytea[])"
                ),
                &[&tokens],
            )
            .await
            .with_context(|| format!("write {schema}.readers"))?;
        }
        Ok(())
    }

    /// Project a batch inside the transaction that wrote it: record its
    /// identity events, then copy its rows into the orgs their parties belong
    /// to. With `replace`, the batch replaces everything stored for its blocks.
    pub(crate) async fn project_in_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        blocks: &[BlockRow],
        txs: &[TxRow],
        logs: &[LogRow],
        receipts: &[ReceiptRow],
        replace: bool,
    ) -> Result<OrgBatch> {
        if blocks.is_empty() && txs.is_empty() && logs.is_empty() {
            return Ok(OrgBatch::default());
        }
        lock(tx).await?;

        let mut event_blocks: BTreeSet<i64> = logs.iter().map(|l| l.block_num).collect();
        if replace {
            event_blocks.extend(blocks.iter().map(|b| b.num));
        }
        let event_blocks: Vec<i64> = event_blocks.into_iter().collect();
        let events: Vec<IdentityEvent> = logs
            .iter()
            .filter_map(|log| decode_identity_event(log, &self.identity))
            .collect();
        let mut changed = false;
        if !event_blocks.is_empty() {
            changed |= tx
                .execute(
                    "DELETE FROM zone_identity_events WHERE block_num = ANY($1::int8[])",
                    &[&event_blocks],
                )
                .await?
                > 0;
        }
        if !events.is_empty() {
            insert_events(tx, &events, true).await?;
            changed = true;
        }
        if changed {
            self.apply_identity_state(tx).await?;
        }

        let parties = batch_parties(txs, logs);
        let membership = load_membership(tx, parties.values().flatten().copied()).await?;
        let mut batch = classify(blocks, txs, logs, receipts, &membership);
        if !batch.is_empty() {
            let search_path: String = tx
                .query_one("SELECT current_setting('search_path')", &[])
                .await?
                .get(0);
            for (org_id, rows) in &mut batch.orgs {
                let schema = Self::org_schema(*org_id);
                self.seal_rows(tx, *org_id, rows).await?;
                if replace {
                    let nums: Vec<i64> = rows.blocks.iter().map(|b| b.num).collect();
                    tx.batch_execute(&format!(
                        "DELETE FROM {schema}.logs WHERE block_num = ANY('{{{n}}}'::int8[]); \
                         DELETE FROM {schema}.receipts WHERE block_num = ANY('{{{n}}}'::int8[]); \
                         DELETE FROM {schema}.txs WHERE block_num = ANY('{{{n}}}'::int8[]); \
                         DELETE FROM {schema}.blocks WHERE num = ANY('{{{n}}}'::int8[]);",
                        n = nums
                            .iter()
                            .map(i64::to_string)
                            .collect::<Vec<_>>()
                            .join(",")
                    ))
                    .await?;
                }
                tx.execute("SELECT set_config('search_path', $1, true)", &[&schema])
                    .await?;
                writer::insert_rows_in_tx(tx, &rows.blocks, &rows.txs, &rows.logs, &rows.receipts)
                    .await
                    .with_context(|| format!("project rows into {schema}"))?;
            }
            tx.execute(
                "SELECT set_config('search_path', $1, true)",
                &[&search_path],
            )
            .await?;
        }

        if let Some(max_block) = blocks.iter().map(|b| b.num).max() {
            tx.execute(
                "UPDATE zone_identity.projection_state \
                 SET live_through_block = GREATEST(COALESCE(live_through_block, $1), $1)",
                &[&max_block],
            )
            .await?;
        }
        Ok(batch)
    }

    /// Write a projected batch into the per-org ClickHouse databases.
    pub(crate) async fn write_clickhouse(&self, batch: &OrgBatch) -> Result<()> {
        if self.clickhouse.is_none() {
            return Ok(());
        }
        for (org_id, rows) in &batch.orgs {
            let sink = self.ensure_clickhouse_org(*org_id).await?;
            sink.write_txs(&rows.txs).await?;
            sink.write_logs(&rows.logs).await?;
            sink.write_receipts(&rows.receipts).await?;
            sink.write_blocks(&rows.blocks).await?;
        }
        Ok(())
    }

    /// Project a batch written only to ClickHouse (the tiered archive),
    /// using the membership PostgreSQL holds now.
    pub(crate) async fn project_clickhouse_only(
        &self,
        pool: &Pool,
        blocks: &[BlockRow],
        txs: &[TxRow],
        logs: &[LogRow],
        receipts: &[ReceiptRow],
    ) -> Result<()> {
        if self.clickhouse.is_none() || txs.is_empty() && logs.is_empty() {
            return Ok(());
        }
        let conn = pool.get().await?;
        let parties = batch_parties(txs, logs);
        let membership = load_membership(&**conn, parties.values().flatten().copied()).await?;
        let mut batch = classify(blocks, txs, logs, receipts, &membership);
        for (org_id, rows) in &mut batch.orgs {
            self.seal_rows(&**conn, *org_id, rows).await?;
        }
        self.write_clickhouse(&batch).await
    }

    /// Seals the account addresses of an org's rows in place and records new tokens in its
    /// address book. The rows come from the full-zone copy, so their zone tokens are opened
    /// first. A no-op without `[chains.orgs.seal]`.
    async fn seal_rows<C: GenericClient + Sync>(
        &self,
        client: &C,
        org_id: i64,
        rows: &mut OrgRows,
    ) -> Result<()> {
        let Some(sealer) = &self.sealer else {
            return Ok(());
        };
        sealer
            .unseal_zone(client, &mut rows.txs, &mut rows.logs, &mut rows.receipts)
            .await
            .with_context(|| format!("open zone tokens for org {org_id}"))?;
        let entries = sealer
            .seal(org_id, &mut rows.txs, &mut rows.logs, &mut rows.receipts)
            .await
            .with_context(|| format!("seal org {org_id}"))?;
        let written =
            super::org_seal::write_book(client, &Self::org_schema(org_id), &entries).await;
        if written.is_err() {
            sealer.forget();
        }
        written
    }

    /// The ClickHouse sink of org `org_id`, creating its database, tables and
    /// certificate-authenticated user first if this process has not yet.
    async fn ensure_clickhouse_org(&self, org_id: i64) -> Result<ClickHouseSink> {
        let ch = self
            .clickhouse
            .as_ref()
            .context("ClickHouse org projection is not enabled")?;
        let database = format!("{}_org_{org_id}", ch.database());
        let sink = ch.for_database(&database)?;
        let mut ready = self.clickhouse_ready.lock().await;
        if ready.contains(&org_id) {
            return Ok(sink);
        }
        sink.ensure_base_table_copies(ch.database()).await?;
        let user = self.org_role(org_id);
        let cn = self.org_cert_cn(org_id);
        ch.execute_unscoped(&format!(
            "CREATE USER IF NOT EXISTS {user} IDENTIFIED WITH ssl_certificate CN '{cn}'"
        ))
        .await?;
        ch.execute_unscoped(&format!("GRANT SELECT ON {database}.* TO {user}"))
            .await?;
        ready.insert(org_id);
        info!(chain = %self.chain_name, org_id, database = %database, "ClickHouse org provisioned");
        Ok(sink)
    }

    /// Roll org data back for a reorg: delete projected rows and identity
    /// events from `from_block` onwards and rebuild identity state.
    pub async fn rollback_from(&self, pool: &Pool, from_block: u64) -> Result<()> {
        let from = i64::try_from(from_block).context("reorg block exceeds i64")?;
        let mut conn = pool.get().await?;
        let tx = conn.transaction().await?;
        lock(&tx).await?;
        let schemas: Vec<String> = tx
            .query(
                "SELECT nspname::text FROM pg_namespace WHERE nspname ~ '^org_[0-9]+$'",
                &[],
            )
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        for schema in &schemas {
            tx.batch_execute(&format!(
                "DELETE FROM {schema}.logs WHERE block_num >= {from}; \
                 DELETE FROM {schema}.receipts WHERE block_num >= {from}; \
                 DELETE FROM {schema}.txs WHERE block_num >= {from}; \
                 DELETE FROM {schema}.blocks WHERE num >= {from};"
            ))
            .await?;
        }
        tx.execute(
            "DELETE FROM zone_identity_events WHERE block_num >= $1",
            &[&from],
        )
        .await?;
        let state = self.apply_identity_state(&tx).await?;
        tx.execute(
            "UPDATE zone_identity.projection_state \
             SET live_through_block = LEAST(live_through_block, $1::int8 - 1)",
            &[&from],
        )
        .await?;
        tx.commit().await?;

        if self.clickhouse.is_some() {
            let org_ids: BTreeSet<i64> = schemas
                .iter()
                .filter_map(|s| s.strip_prefix("org_")?.parse().ok())
                .chain(state.org_ids())
                .collect();
            for org_id in org_ids {
                self.ensure_clickhouse_org(org_id)
                    .await?
                    .delete_base_from(from_block)
                    .await?;
            }
        }
        info!(chain = %self.chain_name, from_block, "Org projection rolled back for reorg");
        Ok(())
    }

    /// Copy one chunk of a joined account's stored history into its org.
    /// Returns false when no backfill is pending.
    pub async fn backfill_step(&self, pool: &Pool) -> Result<bool> {
        let mut conn = pool.get().await?;
        let Some(job) = conn
            .query_opt(
                "SELECT b.account, b.org_id, b.target_block, b.pg_through, b.ch_target, \
                        b.ch_through, m.removed_block \
                 FROM zone_org_backfill b \
                 JOIN zone_identity.members m ON m.account = b.account AND m.org_id = b.org_id \
                 WHERE b.pg_through < b.target_block \
                    OR ($1 AND (b.ch_target IS NULL OR b.ch_through < b.ch_target)) \
                 ORDER BY b.org_id, b.account LIMIT 1",
                &[&self.clickhouse.is_some()],
            )
            .await?
        else {
            return Ok(false);
        };
        let account_hex: String = job.get(0);
        let org_id: i64 = job.get(1);
        let target: i64 = job.get(2);
        let pg_through: i64 = job.get(3);
        let ch_target: Option<i64> = job.get(4);
        let ch_through: i64 = job.get(5);
        let removed: Option<i64> = job.get(6);
        let account = parse_hex_address(&account_hex)
            .with_context(|| format!("invalid member account '{account_hex}'"))?;
        // History stops before removal.
        let limit = removed.map_or(i64::MAX, |r| r - 1);

        if pg_through < target {
            let lo = pg_through + 1;
            let hi = (lo + BACKFILL_CHUNK_BLOCKS - 1).min(target);
            let tx = conn.transaction().await?;
            lock(&tx).await?;
            if lo <= hi.min(limit) {
                copy_member_rows_pg(self, &tx, org_id, &account, lo, hi.min(limit)).await?;
            }
            tx.execute(
                "UPDATE zone_org_backfill SET pg_through = GREATEST(pg_through, $3) \
                 WHERE account = $1 AND org_id = $2",
                &[&account_hex, &org_id, &hi],
            )
            .await?;
            tx.commit().await?;
            debug!(org_id, account = %account_hex, from = lo, to = hi, "Org backfill chunk (postgres)");
            if hi >= target {
                info!(chain = %self.chain_name, org_id, account = %account_hex, through = target, "Org member history copied (postgres)");
            }
            return Ok(true);
        }

        let Some(ch) = &self.clickhouse else {
            return Ok(false);
        };
        let Some(ch_target) = ch_target else {
            // Anything archived before the account joined is at or below the
            // archive's head now; later archive writes are projected live.
            let archive_max = ch.max_block_num().await?.unwrap_or(0);
            conn.execute(
                "UPDATE zone_org_backfill SET ch_target = $3 WHERE account = $1 AND org_id = $2",
                &[&account_hex, &org_id, &target.max(archive_max)],
            )
            .await?;
            return Ok(true);
        };
        let lo = ch_through + 1;
        let hi = (lo + BACKFILL_CHUNK_BLOCKS - 1).min(ch_target);
        if lo <= hi.min(limit) {
            let sink = self.ensure_clickhouse_org(org_id).await?;
            let membership = load_org_membership(&**conn, org_id).await?;
            copy_member_rows_clickhouse(
                self,
                &**conn,
                ch,
                &sink,
                org_id,
                &membership,
                &account,
                lo,
                hi.min(limit),
            )
            .await?;
        }
        conn.execute(
            "UPDATE zone_org_backfill SET ch_through = GREATEST(ch_through, $3) \
             WHERE account = $1 AND org_id = $2",
            &[&account_hex, &org_id, &hi],
        )
        .await?;
        if hi >= ch_target {
            info!(chain = %self.chain_name, org_id, account = %account_hex, through = ch_target, "Org member history copied (clickhouse)");
        }
        Ok(true)
    }

    /// Run member backfills until shutdown.
    pub async fn run_backfill(self: Arc<Self>, pool: Pool, mut shutdown: broadcast::Receiver<()>) {
        loop {
            let idle = tokio::select! {
                _ = shutdown.recv() => return,
                result = self.backfill_step(&pool) => match result {
                    Ok(worked) => !worked,
                    Err(e) => {
                        // A failed chunk may have lost the book entries of tokens it made.
                        self.forget_tokens();
                        warn!(error = %e, chain = %self.chain_name, "Org member backfill failed, retrying");
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        false
                    }
                },
            };
            if idle {
                tokio::select! {
                    _ = shutdown.recv() => return,
                    () = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
            }
        }
    }
}

async fn lock(tx: &tokio_postgres::Transaction<'_>) -> Result<()> {
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&PROJECTION_LOCK])
        .await
        .context("take org projection lock")?;
    Ok(())
}

fn create_role_sql(role: &str) -> String {
    // Org roles never log in: the serving role switches to one with SET LOCAL ROLE inside a
    // request's read-only transaction, after verifying that request's access token.
    format!(
        "DO $$ BEGIN
             IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN
                 CREATE ROLE {q} NOLOGIN NOINHERIT;
             END IF;
         END $$;
         ALTER ROLE {q} WITH NOLOGIN NOINHERIT PASSWORD NULL;
",
        q = quote_ident(role),
    )
}

async fn insert_events(
    tx: &tokio_postgres::Transaction<'_>,
    events: &[IdentityEvent],
    replace: bool,
) -> Result<()> {
    if events.is_empty() {
        return Ok(());
    }
    let blocks: Vec<i64> = events.iter().map(|e| e.block_num).collect();
    let idxs: Vec<i32> = events.iter().map(|e| e.log_idx).collect();
    let kinds: Vec<&str> = events.iter().map(|e| e.kind.as_str()).collect();
    let orgs: Vec<i64> = events.iter().map(|e| e.org_id).collect();
    let addresses: Vec<&str> = events.iter().map(|e| e.address.as_str()).collect();
    let allowed: Vec<Option<bool>> = events.iter().map(|e| e.allowed).collect();
    let conflict = if replace {
        "ON CONFLICT (block_num, log_idx) DO UPDATE SET kind = EXCLUDED.kind, \
         org_id = EXCLUDED.org_id, address = EXCLUDED.address, allowed = EXCLUDED.allowed"
    } else {
        "ON CONFLICT (block_num, log_idx) DO NOTHING"
    };
    tx.execute(
        &format!(
            "INSERT INTO zone_identity_events (block_num, log_idx, kind, org_id, address, allowed) \
             SELECT * FROM unnest($1::int8[], $2::int4[], $3::text[], $4::int8[], $5::text[], $6::bool[]) \
             {conflict}"
        ),
        &[&blocks, &idxs, &kinds, &orgs, &addresses, &allowed],
    )
    .await
    .context("store identity events")?;
    Ok(())
}

fn padded(account: &[u8; 20]) -> Vec<u8> {
    let mut word = vec![0u8; 12];
    word.extend_from_slice(account);
    word
}

fn transfer_topics() -> Vec<Vec<u8>> {
    vec![
        Transfer::SIGNATURE_HASH.to_vec(),
        TransferWithMemo::SIGNATURE_HASH.to_vec(),
    ]
}

/// Copy the stored rows of `account`'s transactions in `[lo, hi]` from
/// PostgreSQL's `public` tables into `org_<org_id>`.
async fn copy_member_rows_pg(
    projector: &OrgProjector,
    tx: &tokio_postgres::Transaction<'_>,
    org_id: i64,
    account: &[u8; 20],
    lo: i64,
    hi: i64,
) -> Result<()> {
    let schema = OrgProjector::org_schema(org_id);
    let address = account.to_vec();
    let word = padded(account);
    tx.batch_execute(
        "CREATE TEMP TABLE IF NOT EXISTS zone_org_match (block_num INT8, tx_idx INT4) \
         ON COMMIT DELETE ROWS",
    )
    .await?;
    tx.execute(
        r#"INSERT INTO zone_org_match
           SELECT DISTINCT block_num, tx_idx FROM (
               SELECT block_num, idx AS tx_idx FROM public.txs
               WHERE block_num BETWEEN $1 AND $2 AND ("from" = $3 OR "to" = $3)
               UNION ALL
               SELECT block_num, tx_idx FROM public.logs
               WHERE block_num BETWEEN $1 AND $2 AND (
                   (topic0 = ANY($5) AND (topic1 = $4 OR topic2 = $4))
                   OR (address = $6 AND topic0 = $7 AND topic3 = $4)
                   OR (address = $6 AND topic0 = $8 AND topic1 = $4)
                   OR (address = $9 AND topic0 = $10 AND topic2 = $4))
           ) m"#,
        &[
            &lo,
            &hi,
            &address,
            &word,
            &transfer_topics(),
            &ZONE_INBOX.to_vec(),
            &DepositProcessed::SIGNATURE_HASH.to_vec(),
            &VirtualDepositProcessed::SIGNATURE_HASH.to_vec(),
            &ZONE_OUTBOX.to_vec(),
            &WithdrawalRequested::SIGNATURE_HASH.to_vec(),
        ],
    )
    .await
    .context("find member transactions")?;

    let matched = "(block_num, {idx}) IN (SELECT block_num, tx_idx FROM zone_org_match)";
    let range = "block_num BETWEEN $1 AND $2";
    let txs: Vec<TxRow> = tx
        .query(
            &format!(
                "SELECT block_num, block_timestamp, idx, hash, type, \"from\", \"to\", value, \
                 input, gas_limit, max_fee_per_gas, max_priority_fee_per_gas, gas_used, \
                 nonce_key, nonce, fee_token, fee_payer, calls, call_count, valid_before, \
                 valid_after, signature_type FROM public.txs WHERE {range} AND {}",
                matched.replace("{idx}", "idx")
            ),
            &[&lo, &hi],
        )
        .await?
        .iter()
        .map(|r| TxRow {
            block_num: r.get(0),
            block_timestamp: r.get(1),
            idx: r.get(2),
            hash: r.get(3),
            tx_type: r.get(4),
            from: r.get(5),
            to: r.get(6),
            value: r.get(7),
            input: r.get(8),
            gas_limit: r.get(9),
            max_fee_per_gas: r.get(10),
            max_priority_fee_per_gas: r.get(11),
            gas_used: r.get(12),
            nonce_key: r.get(13),
            nonce: r.get(14),
            fee_token: r.get(15),
            fee_payer: r.get(16),
            calls: r.get(17),
            call_count: r.get(18),
            valid_before: r.get(19),
            valid_after: r.get(20),
            signature_type: r.get(21),
        })
        .collect();
    let logs: Vec<LogRow> = tx
        .query(
            &format!(
                "SELECT block_num, block_timestamp, log_idx, tx_idx, tx_hash, address, selector, \
                 topic0, topic1, topic2, topic3, data, is_virtual_forward FROM public.logs \
                 WHERE {range} AND {}",
                matched.replace("{idx}", "tx_idx")
            ),
            &[&lo, &hi],
        )
        .await?
        .iter()
        .map(|r| LogRow {
            block_num: r.get(0),
            block_timestamp: r.get(1),
            log_idx: r.get(2),
            tx_idx: r.get(3),
            tx_hash: r.get(4),
            address: r.get(5),
            selector: r.get(6),
            topic0: r.get(7),
            topic1: r.get(8),
            topic2: r.get(9),
            topic3: r.get(10),
            data: r.get(11),
            is_virtual_forward: r.get(12),
        })
        .collect();
    let receipts: Vec<ReceiptRow> = tx
        .query(
            &format!(
                "SELECT block_num, block_timestamp, tx_idx, tx_hash, \"from\", \"to\", \
                 contract_address, gas_used, cumulative_gas_used, effective_gas_price, status, \
                 fee_payer FROM public.receipts WHERE {range} AND {}",
                matched.replace("{idx}", "tx_idx")
            ),
            &[&lo, &hi],
        )
        .await?
        .iter()
        .map(|r| ReceiptRow {
            block_num: r.get(0),
            block_timestamp: r.get(1),
            tx_idx: r.get(2),
            tx_hash: r.get(3),
            from: r.get(4),
            to: r.get(5),
            contract_address: r.get(6),
            gas_used: r.get(7),
            cumulative_gas_used: r.get(8),
            effective_gas_price: r.get(9),
            status: r.get(10),
            fee_payer: r.get(11),
            tx_type: None,
            fee_token: None,
        })
        .collect();
    let blocks: Vec<BlockRow> = tx
        .query(
            "SELECT num, hash, parent_hash, timestamp, timestamp_ms, gas_limit, gas_used, miner, \
             extra_data, consensus_proposer FROM public.blocks \
             WHERE num BETWEEN $1 AND $2 AND num IN (SELECT block_num FROM zone_org_match)",
            &[&lo, &hi],
        )
        .await?
        .iter()
        .map(|r| BlockRow {
            num: r.get(0),
            hash: r.get(1),
            parent_hash: r.get(2),
            timestamp: r.get(3),
            timestamp_ms: r.get(4),
            gas_limit: r.get(5),
            gas_used: r.get(6),
            miner: r.get(7),
            extra_data: r.get(8),
            consensus_proposer: r.get(9),
        })
        .collect();

    // Classify against the whole org, as live projection would have, so a
    // transaction another member sent stays whole.
    let membership = load_org_membership(tx, org_id).await?;
    let Some(mut rows) = classify(&blocks, &txs, &logs, &receipts, &membership)
        .orgs
        .remove(&org_id)
    else {
        return Ok(());
    };
    projector.seal_rows(tx, org_id, &mut rows).await?;
    if !rows.whole.is_empty() {
        let (nums, idxs): (Vec<i64>, Vec<i32>) = rows.whole.iter().copied().unzip();
        for (table, idx) in [("txs", "idx"), ("receipts", "tx_idx"), ("logs", "tx_idx")] {
            tx.execute(
                &format!(
                    "DELETE FROM {schema}.{table} WHERE (block_num, {idx}) IN \
                     (SELECT * FROM unnest($1::int8[], $2::int4[]))"
                ),
                &[&nums, &idxs],
            )
            .await?;
        }
    }
    let search_path: String = tx
        .query_one("SELECT current_setting('search_path')", &[])
        .await?
        .get(0);
    tx.execute("SELECT set_config('search_path', $1, true)", &[&schema])
        .await?;
    writer::insert_rows_in_tx(tx, &rows.blocks, &rows.txs, &rows.logs, &rows.receipts)
        .await
        .with_context(|| format!("copy member rows into {schema}"))?;
    tx.execute(
        "SELECT set_config('search_path', $1, true)",
        &[&search_path],
    )
    .await?;
    Ok(())
}

/// Current members of `org_id`.
async fn load_org_membership<C: GenericClient + Sync>(
    client: &C,
    org_id: i64,
) -> Result<Membership> {
    let rows = client
        .query(
            "SELECT account, removed_block FROM zone_identity.members WHERE org_id = $1",
            &[&org_id],
        )
        .await
        .context("load org members")?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            let account: String = row.get(0);
            Some((parse_hex_address(&account)?, (org_id, row.get(1))))
        })
        .collect())
}

/// Copy `account`'s transactions in `[lo, hi]` from the chain's ClickHouse
/// archive into `org_sink`'s database, by the same rules as live projection.
#[allow(clippy::too_many_arguments)]
async fn copy_member_rows_clickhouse<C: GenericClient + Sync>(
    projector: &OrgProjector,
    client: &C,
    ch: &ClickHouseSink,
    org_sink: &ClickHouseSink,
    org_id: i64,
    membership: &Membership,
    account: &[u8; 20],
    lo: i64,
    hi: i64,
) -> Result<()> {
    let db = ch.database();
    let address = hex_address(account);
    let word = format!("0x{}", hex::encode(padded(account)));
    let topics = transfer_topics()
        .iter()
        .map(|t| format!("'0x{}'", hex::encode(t)))
        .collect::<Vec<_>>()
        .join(", ");
    let inbox = hex_address(ZONE_INBOX.as_slice());
    let outbox = hex_address(ZONE_OUTBOX.as_slice());
    let deposit = format!("0x{}", hex::encode(DepositProcessed::SIGNATURE_HASH));
    let virtual_deposit = format!("0x{}", hex::encode(VirtualDepositProcessed::SIGNATURE_HASH));
    let withdrawal = format!("0x{}", hex::encode(WithdrawalRequested::SIGNATURE_HASH));
    let matches = format!(
        "SELECT block_num, idx AS tx_idx FROM {db}.txs \
         WHERE block_num BETWEEN {lo} AND {hi} AND (`from` = '{address}' OR `to` = '{address}') \
         UNION DISTINCT \
         SELECT block_num, tx_idx FROM {db}.logs \
         WHERE block_num BETWEEN {lo} AND {hi} AND ( \
             (topic0 IN ({topics}) AND (topic1 = '{word}' OR topic2 = '{word}')) \
             OR (address = '{inbox}' AND topic0 = '{deposit}' AND topic3 = '{word}') \
             OR (address = '{inbox}' AND topic0 = '{virtual_deposit}' AND topic1 = '{word}') \
             OR (address = '{outbox}' AND topic0 = '{withdrawal}' AND topic2 = '{word}'))"
    );
    let batch = ch.read_matching_archive_rows(lo, hi, &matches).await?;
    let Some(mut rows) = classify(
        &batch.blocks,
        &batch.txs,
        &batch.logs,
        &batch.receipts,
        membership,
    )
    .orgs
    .remove(&org_id) else {
        return Ok(());
    };
    projector.seal_rows(client, org_id, &mut rows).await?;
    // Tables are ReplacingMergeTree on the same keys: a whole copy written
    // here replaces a redacted one at merge time (and under FINAL).
    org_sink.write_txs(&rows.txs).await?;
    org_sink.write_logs(&rows.logs).await?;
    org_sink.write_receipts(&rows.receipts).await?;
    org_sink.write_blocks(&rows.blocks).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const IDENTITY: [u8; 20] = {
        let mut a = [0u8; 20];
        a[0] = 0x1c;
        a[19] = 0x03;
        a
    };

    fn addr(n: u8) -> [u8; 20] {
        [n; 20]
    }

    fn word_of(n: u64) -> Vec<u8> {
        let mut w = vec![0u8; 24];
        w.extend_from_slice(&n.to_be_bytes());
        w
    }

    fn log(
        block: i64,
        idx: i32,
        tx_idx: i32,
        address: [u8; 20],
        topics: Vec<Vec<u8>>,
        data: Vec<u8>,
    ) -> LogRow {
        let mut topics = topics.into_iter();
        LogRow {
            block_num: block,
            log_idx: idx,
            tx_idx,
            address: address.to_vec(),
            topic0: topics.next(),
            topic1: topics.next(),
            topic2: topics.next(),
            topic3: topics.next(),
            data,
            ..LogRow::default()
        }
    }

    fn member_added(block: i64, idx: i32, account: [u8; 20], org: u64) -> LogRow {
        log(
            block,
            idx,
            0,
            IDENTITY,
            vec![
                MemberAdded::SIGNATURE_HASH.to_vec(),
                padded(&account),
                word_of(org),
            ],
            vec![],
        )
    }

    #[test]
    fn decodes_identity_events() {
        let org = log(
            1,
            0,
            0,
            IDENTITY,
            vec![OrgCreated::SIGNATURE_HASH.to_vec(), word_of(7)],
            padded(&addr(0xaa)),
        );
        let e = decode_identity_event(&org, &IDENTITY).unwrap();
        assert_eq!(e.kind, IdentityEventKind::OrgCreated);
        assert_eq!(e.org_id, 7);
        assert_eq!(e.address, hex_address(&addr(0xaa)));

        let reader = log(
            2,
            1,
            0,
            IDENTITY,
            vec![
                ReaderUpdated::SIGNATURE_HASH.to_vec(),
                word_of(7),
                padded(&addr(0xbb)),
            ],
            word_of(1),
        );
        let e = decode_identity_event(&reader, &IDENTITY).unwrap();
        assert_eq!(e.kind, IdentityEventKind::ReaderUpdated);
        assert_eq!(e.allowed, Some(true));

        let m = decode_identity_event(&member_added(3, 0, addr(1), 7), &IDENTITY).unwrap();
        assert_eq!((m.kind, m.org_id), (IdentityEventKind::MemberAdded, 7));

        // Same event from another contract is ignored.
        let mut other = member_added(3, 0, addr(1), 7);
        other.address = addr(9).to_vec();
        assert!(decode_identity_event(&other, &IDENTITY).is_none());
    }

    #[test]
    fn state_applies_events_in_order() {
        let a = hex_address(&addr(1));
        let event = |block, kind, org_id, address: &str| IdentityEvent {
            block_num: block,
            log_idx: 0,
            kind,
            org_id,
            address: address.to_string(),
            allowed: None,
        };
        let events = vec![
            event(1, IdentityEventKind::OrgCreated, 1, "0xadmin"),
            event(2, IdentityEventKind::MemberAdded, 1, &a),
            event(3, IdentityEventKind::OrgAdminUpdated, 1, "0xadmin2"),
            event(4, IdentityEventKind::MemberRemoved, 2, &a),
            event(5, IdentityEventKind::MemberRemoved, 1, &a),
        ];
        let state = IdentityState::from_events(&events);
        assert_eq!(state.orgs[&1].admin, "0xadmin2");
        assert_eq!(state.orgs[&1].created_block, Some(1));
        assert_eq!(state.orgs[&1].admin_updated_block, Some(3));
        // Removal from another org does not apply.
        assert_eq!(state.members[&a].removed_block, Some(5));
        assert_eq!(state.members[&a].added_block, 2);
    }

    #[test]
    fn classifies_by_tx_and_log_parties() {
        let tx = |block, idx, from: [u8; 20], to: [u8; 20]| TxRow {
            block_num: block,
            idx,
            from: from.to_vec(),
            to: Some(to.to_vec()),
            ..TxRow::default()
        };
        let token = addr(0x20);
        let txs = vec![
            // a (org 1) pays b (org 2) via the token: both orgs.
            tx(10, 0, addr(1), token),
            // c (no org) pays d (no org): no org.
            tx(10, 1, addr(3), token),
            // c sends to a, after a's removal: no org.
            tx(12, 0, addr(3), token),
        ];
        let transfer = |block, idx, tx_idx, from: [u8; 20], to: [u8; 20]| {
            log(
                block,
                idx,
                tx_idx,
                token,
                vec![
                    Transfer::SIGNATURE_HASH.to_vec(),
                    padded(&from),
                    padded(&to),
                ],
                word_of(5),
            )
        };
        let logs = vec![
            transfer(10, 0, 0, addr(1), addr(2)),
            transfer(10, 1, 1, addr(3), addr(4)),
            transfer(12, 0, 0, addr(3), addr(1)),
        ];
        let blocks: Vec<BlockRow> = [10, 12]
            .into_iter()
            .map(|num| BlockRow {
                num,
                hash: vec![],
                parent_hash: vec![],
                timestamp: chrono::Utc::now(),
                timestamp_ms: 0,
                gas_limit: 0,
                gas_used: 0,
                miner: vec![],
                extra_data: None,
                consensus_proposer: None,
            })
            .collect();
        let membership: Membership = [(addr(1), (1, Some(11))), (addr(2), (2, None))]
            .into_iter()
            .collect();
        let batch = classify(&blocks, &txs, &logs, &[], &membership);
        assert_eq!(batch.orgs.keys().copied().collect::<Vec<_>>(), vec![1, 2]);
        for org in [1, 2] {
            let rows = &batch.orgs[&org];
            assert_eq!(rows.txs.len(), 1);
            assert_eq!((rows.txs[0].block_num, rows.txs[0].idx), (10, 0));
            assert_eq!(rows.logs.len(), 1);
            assert_eq!(rows.blocks.len(), 1);
            assert_eq!(rows.blocks[0].num, 10);
        }
        // Sent by org 1's member: whole there, redacted for org 2.
        assert!(batch.orgs[&1].whole.contains(&(10, 0)));
        assert!(batch.orgs[&2].whole.is_empty());
        assert_eq!(batch.orgs[&2].txs[0].input, Vec::<u8>::new());
        assert_eq!(batch.orgs[&2].txs[0].calls, None);
    }

    /// Orgs are classified by zone token, so every address ZoneIdentity events name and every
    /// party of a log must sit in a sealed slot.
    #[test]
    fn sealing_covers_every_identity_address_and_party() {
        use super::super::org_seal::{OrgSealer, Transit};
        let transit = Transit::with_token(reqwest::Client::new(), "http://127.0.0.1:1", "m", "t");
        let sealer = with_zone_events(OrgSealer::with_transit(
            crate::address_rules::AddressRules::new(&[], &[], &[]).unwrap(),
            transit,
            "p-".into(),
        ));
        let token = addr(0x20);
        let logs = vec![
            log(
                1,
                0,
                0,
                IDENTITY,
                vec![OrgCreated::SIGNATURE_HASH.to_vec(), word_of(1)],
                padded(&addr(1)),
            ),
            log(
                1,
                1,
                0,
                IDENTITY,
                vec![OrgAdminUpdated::SIGNATURE_HASH.to_vec(), word_of(1)],
                padded(&addr(2)),
            ),
            member_added(1, 2, addr(3), 1),
            log(
                1,
                3,
                0,
                IDENTITY,
                vec![
                    MemberRemoved::SIGNATURE_HASH.to_vec(),
                    padded(&addr(4)),
                    word_of(1),
                ],
                vec![],
            ),
            log(
                1,
                4,
                0,
                IDENTITY,
                vec![
                    ReaderUpdated::SIGNATURE_HASH.to_vec(),
                    word_of(1),
                    padded(&addr(5)),
                ],
                word_of(1),
            ),
            log(
                1,
                5,
                0,
                ZONE_INBOX.into_array(),
                vec![
                    DepositProcessed::SIGNATURE_HASH.to_vec(),
                    vec![1; 32],
                    padded(&addr(6)),
                    padded(&addr(7)),
                ],
                vec![],
            ),
            log(
                1,
                6,
                0,
                ZONE_INBOX.into_array(),
                vec![
                    VirtualDepositProcessed::SIGNATURE_HASH.to_vec(),
                    padded(&addr(8)),
                    padded(&addr(9)),
                    vec![2; 32],
                ],
                vec![],
            ),
            log(
                1,
                7,
                0,
                ZONE_OUTBOX.into_array(),
                vec![
                    WithdrawalRequested::SIGNATURE_HASH.to_vec(),
                    word_of(1),
                    padded(&addr(10)),
                ],
                vec![],
            ),
            log(
                1,
                8,
                0,
                token,
                vec![
                    Transfer::SIGNATURE_HASH.to_vec(),
                    padded(&addr(11)),
                    padded(&addr(12)),
                ],
                word_of(5),
            ),
            log(
                1,
                9,
                0,
                token,
                vec![
                    TransferWithMemo::SIGNATURE_HASH.to_vec(),
                    padded(&addr(13)),
                    padded(&addr(14)),
                    vec![3; 32],
                ],
                word_of(5),
            ),
        ];
        let sealed = sealer.rules().collect(&[], &logs, &[]);
        let mut named = 0;
        for log in &logs {
            let mut addresses = log_parties(log);
            if let Some(event) = decode_identity_event(log, &IDENTITY) {
                addresses.push(parse_hex_address(&event.address).unwrap());
            }
            for address in addresses {
                named += 1;
                assert!(
                    sealed.contains(&address),
                    "{address:?} in {log:?} is not sealed"
                );
            }
        }
        assert_eq!(named, 12);
    }

    #[test]
    fn deposit_and_withdrawal_parties() {
        let account = addr(7);
        let deposit = log(
            1,
            0,
            0,
            ZONE_INBOX.into_array(),
            vec![
                DepositProcessed::SIGNATURE_HASH.to_vec(),
                vec![1; 32],
                padded(&addr(8)),
                padded(&account),
            ],
            vec![],
        );
        assert_eq!(log_parties(&deposit), vec![account]);
        let withdrawal = log(
            1,
            1,
            0,
            ZONE_OUTBOX.into_array(),
            vec![
                WithdrawalRequested::SIGNATURE_HASH.to_vec(),
                word_of(1),
                padded(&account),
            ],
            vec![],
        );
        assert_eq!(log_parties(&withdrawal), vec![account]);
        // A deposit event from anywhere but the inbox names nobody.
        let mut spoofed = deposit.clone();
        spoofed.address = addr(9).to_vec();
        assert_eq!(log_parties(&spoofed), Vec::<[u8; 20]>::new());
    }
}
