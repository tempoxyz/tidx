//! TIP-1180 per-org projection, against a real PostgreSQL (and ClickHouse
//! when one is reachable).
//!
//! Each test creates its own database and chain name so the org roles it
//! provisions (which are cluster-wide) never collide; it needs a superuser
//! `DATABASE_URL` to create databases and roles.

mod common;

use std::sync::Arc;

use alloy::sol;
use alloy::sol_types::SolEvent;
use chrono::{DateTime, TimeZone, Utc};
use tidx::config::ChainConfig;
use tidx::db::{Pool, create_pool, run_migrations};
use tidx::sync::ch_sink::ClickHouseSink;
use tidx::sync::orgs::OrgProjector;
use tidx::sync::sink::SinkSet;
use tidx::types::{BlockRow, LogRow, ReceiptRow, TxRow};
use tokio_postgres::NoTls;

sol! {
    event OrgCreated(uint64 indexed orgId, address admin);
    event MemberAdded(address indexed account, uint64 indexed orgId);
    event MemberRemoved(address indexed account, uint64 indexed orgId);
    event ReaderUpdated(uint64 indexed orgId, address indexed reader, bool allowed);
    event Transfer(address indexed from, address indexed to, uint256 amount);
    event DepositProcessed(
        bytes32 indexed depositHash,
        address indexed sender,
        address indexed to,
        address token,
        uint128 amount,
        bytes32 memo
    );
}

const IDENTITY: [u8; 20] = [
    0x1c, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x03,
];
const TOKEN: [u8; 20] = [0x20; 20];
const ZONE_INBOX: [u8; 20] = [
    0x1c, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01,
];
const SEQUENCER: [u8; 20] = [0x5e; 20];
const TEMPO_SENDER: [u8; 20] = [0x77; 20];
const REGISTRAR: [u8; 20] = [0xee; 20];
const ORG_A_MEMBER: [u8; 20] = [0xa1; 20];
const ORG_B_MEMBER: [u8; 20] = [0xb1; 20];
const OUTSIDER: [u8; 20] = [0xc1; 20];
const OUTSIDER_2: [u8; 20] = [0xc2; 20];
const LATE_JOINER: [u8; 20] = [0xd1; 20];

/// A log to emit: contract address, topics, data.
type LogSpec = ([u8; 20], Vec<Vec<u8>>, Vec<u8>);

fn word(n: u64) -> Vec<u8> {
    let mut w = vec![0u8; 24];
    w.extend_from_slice(&n.to_be_bytes());
    w
}

fn padded(a: &[u8; 20]) -> Vec<u8> {
    let mut w = vec![0u8; 12];
    w.extend_from_slice(a);
    w
}

fn ts(block: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 2, 0, 0, 0).unwrap() + chrono::Duration::seconds(block)
}

/// One block of synthetic chain data, built tx by tx.
#[derive(Default)]
struct Block {
    num: i64,
    fork: u8,
    txs: Vec<TxRow>,
    logs: Vec<LogRow>,
    receipts: Vec<ReceiptRow>,
}

impl Block {
    fn new(num: i64) -> Self {
        Self {
            num,
            ..Self::default()
        }
    }

    fn fork(mut self, fork: u8) -> Self {
        self.fork = fork;
        self
    }

    /// Add a transaction from `from` to `to` emitting `logs` (address, topics, data).
    fn tx(mut self, from: [u8; 20], to: [u8; 20], logs: Vec<LogSpec>) -> Self {
        let idx = self.txs.len() as i32;
        let hash = {
            let mut h = vec![self.fork; 32];
            h[..8].copy_from_slice(&self.num.to_be_bytes());
            h[8..12].copy_from_slice(&idx.to_be_bytes());
            h
        };
        self.txs.push(TxRow {
            block_num: self.num,
            block_timestamp: ts(self.num),
            idx,
            hash: hash.clone(),
            tx_type: 2,
            from: from.to_vec(),
            to: Some(to.to_vec()),
            value: "5".into(),
            input: vec![0xab; 4],
            gas_limit: 50_000,
            max_fee_per_gas: "1".into(),
            max_priority_fee_per_gas: "1".into(),
            gas_used: Some(21_000),
            nonce_key: vec![0x11; 32],
            nonce: i64::from(idx) + 7,
            fee_payer: Some(from.to_vec()),
            calls: Some(serde_json::json!([{"to": "0x01", "input": "0xab"}])),
            call_count: 2,
            ..TxRow::default()
        });
        self.receipts.push(ReceiptRow {
            block_num: self.num,
            block_timestamp: ts(self.num),
            tx_idx: idx,
            tx_hash: hash.clone(),
            from: from.to_vec(),
            to: Some(to.to_vec()),
            gas_used: 21_000,
            cumulative_gas_used: 21_000 * (i64::from(idx) + 1),
            effective_gas_price: Some("1".into()),
            status: Some(1),
            fee_payer: Some(from.to_vec()),
            ..ReceiptRow::default()
        });
        for (address, topics, data) in logs {
            let log_idx = self.logs.len() as i32;
            let mut topics = topics.into_iter();
            let topic0 = topics.next();
            self.logs.push(LogRow {
                block_num: self.num,
                block_timestamp: ts(self.num),
                log_idx,
                tx_idx: idx,
                tx_hash: hash.clone(),
                address: address.to_vec(),
                selector: topic0.clone(),
                topic0,
                topic1: topics.next(),
                topic2: topics.next(),
                topic3: topics.next(),
                data,
                is_virtual_forward: false,
            });
        }
        self
    }

    fn row(&self) -> BlockRow {
        let mut hash = vec![self.fork; 32];
        hash[..8].copy_from_slice(&self.num.to_be_bytes());
        let mut parent_hash = vec![0; 32];
        parent_hash[..8].copy_from_slice(&(self.num - 1).to_be_bytes());
        BlockRow {
            num: self.num,
            hash,
            parent_hash,
            timestamp: ts(self.num),
            timestamp_ms: ts(self.num).timestamp_millis(),
            gas_limit: 30_000_000,
            gas_used: 21_000,
            miner: vec![0x99; 20],
            extra_data: Some(vec![1, 2, 3]),
            consensus_proposer: None,
        }
    }
}

fn org_created(org: u64, admin: [u8; 20]) -> LogSpec {
    (
        IDENTITY,
        vec![OrgCreated::SIGNATURE_HASH.to_vec(), word(org)],
        padded(&admin),
    )
}

fn member_added(account: [u8; 20], org: u64) -> LogSpec {
    (
        IDENTITY,
        vec![
            MemberAdded::SIGNATURE_HASH.to_vec(),
            padded(&account),
            word(org),
        ],
        vec![],
    )
}

fn member_removed(account: [u8; 20], org: u64) -> LogSpec {
    (
        IDENTITY,
        vec![
            MemberRemoved::SIGNATURE_HASH.to_vec(),
            padded(&account),
            word(org),
        ],
        vec![],
    )
}

fn reader_updated(org: u64, reader: [u8; 20]) -> LogSpec {
    (
        IDENTITY,
        vec![
            ReaderUpdated::SIGNATURE_HASH.to_vec(),
            word(org),
            padded(&reader),
        ],
        word(1),
    )
}

fn deposit(to: [u8; 20]) -> LogSpec {
    (
        ZONE_INBOX,
        vec![
            DepositProcessed::SIGNATURE_HASH.to_vec(),
            vec![0x42; 32],
            padded(&TEMPO_SENDER),
            padded(&to),
        ],
        [padded(&TOKEN), word(100), vec![0; 32]].concat(),
    )
}

/// SQL bytea literal of an account as a 32-byte topic.
fn topic_sql(account: &[u8; 20]) -> String {
    format!("decode('{}', 'hex')", hex::encode(padded(account)))
}

fn transfer(from: [u8; 20], to: [u8; 20]) -> LogSpec {
    (
        TOKEN,
        vec![
            Transfer::SIGNATURE_HASH.to_vec(),
            padded(&from),
            padded(&to),
        ],
        word(100),
    )
}

/// Org 1 (member A) and org 2 (member B) created at block 1.
fn genesis_orgs() -> Block {
    Block::new(1).tx(
        REGISTRAR,
        IDENTITY,
        vec![
            org_created(1, [0xaa; 20]),
            org_created(2, [0xbb; 20]),
            member_added(ORG_A_MEMBER, 1),
            member_added(ORG_B_MEMBER, 2),
            reader_updated(1, [0xab; 20]),
        ],
    )
}

struct OrgsDb {
    admin_url: String,
    db_name: String,
    url: String,
    pool: Pool,
    chain: ChainConfig,
    orgs: Arc<OrgProjector>,
    sinks: SinkSet,
}

impl OrgsDb {
    async fn new(clickhouse: Option<ClickHouseSink>) -> Option<Self> {
        Self::new_with(clickhouse, None).await
    }

    async fn new_with(
        clickhouse: Option<ClickHouseSink>,
        sealer: Option<tidx::sync::org_seal::OrgSealer>,
    ) -> Option<Self> {
        let Ok(admin_url) = std::env::var("DATABASE_URL") else {
            common::skip("DATABASE_URL not set");
            return None;
        };
        let suffix = format!("{:08x}", rand::random::<u32>());
        let db_name = format!("tidx_orgs_{suffix}");
        let (admin, conn) = match tokio_postgres::connect(&admin_url, NoTls).await {
            Ok(c) => c,
            Err(e) => {
                common::skip(&format!("PostgreSQL unreachable: {e}"));
                return None;
            }
        };
        tokio::spawn(conn);
        admin
            .batch_execute(&format!("CREATE DATABASE {db_name}"))
            .await
            .expect("create test database (needs a superuser DATABASE_URL)");
        let mut url = url::Url::parse(&admin_url).unwrap();
        url.set_path(&db_name);
        let url = url.to_string();
        let pool = create_pool(&url).await.unwrap();
        run_migrations(&pool).await.unwrap();

        let chain: ChainConfig = toml::from_str(&format!(
            r#"
            name = "orgs-test-{suffix}"
            chain_id = 1
            rpc_url = "http://localhost:8545"
            [orgs]
            enabled = true
            clickhouse = {}
            "#,
            clickhouse.is_some()
        ))
        .unwrap();
        let mut projector = OrgProjector::new(&chain, clickhouse.clone())
            .unwrap()
            .unwrap();
        if let Some(sealer) = sealer {
            projector = projector.with_sealer(sealer);
        }
        let orgs = Arc::new(projector);
        orgs.init(&pool).await.unwrap();
        let mut sinks = SinkSet::new(pool.clone());
        if let Some(ch) = clickhouse {
            sinks = sinks.with_clickhouse(ch);
        }
        let sinks = sinks.with_orgs(orgs.clone());
        Some(Self {
            admin_url,
            db_name,
            url,
            pool,
            chain,
            orgs,
            sinks,
        })
    }

    async fn write(&self, block: &Block) {
        self.sinks
            .write_all(&[block.row()], &block.txs, &block.logs, &block.receipts)
            .await
            .unwrap();
    }

    async fn count(&self, sql: &str) -> i64 {
        let conn = self.pool.get().await.unwrap();
        conn.query_one(sql, &[]).await.unwrap().get(0)
    }

    async fn backfill(&self) {
        let mut steps = 0;
        while self.orgs.backfill_step(&self.pool).await.unwrap() {
            steps += 1;
            assert!(steps < 1_000, "backfill did not finish");
        }
    }

    fn role(&self, org: i64) -> String {
        self.orgs.org_role(org)
    }

    async fn drop(self) {
        let slug = self.chain.slug();
        drop(self.sinks);
        drop(self.orgs);
        self.pool.close();
        let (admin, conn) = tokio_postgres::connect(&self.admin_url, NoTls)
            .await
            .unwrap();
        tokio::spawn(conn);
        admin
            .batch_execute(&format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                self.db_name
            ))
            .await
            .unwrap();
        let roles: Vec<String> = admin
            .query(
                "SELECT rolname::text FROM pg_roles WHERE rolname LIKE $1",
                &[&format!("tidx_{slug}_%")],
            )
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        for role in roles {
            admin
                .batch_execute(&format!("DROP ROLE IF EXISTS \"{role}\""))
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn projects_transfers_into_both_orgs_and_skips_non_members() {
    let Some(db) = OrgsDb::new(None).await else {
        return;
    };
    db.write(&genesis_orgs()).await;
    db.write(
        &Block::new(2)
            // A (org 1) pays B (org 2): copied into both orgs.
            .tx(
                ORG_A_MEMBER,
                TOKEN,
                vec![transfer(ORG_A_MEMBER, ORG_B_MEMBER)],
            )
            // Two outsiders: copied nowhere.
            .tx(OUTSIDER, TOKEN, vec![transfer(OUTSIDER, OUTSIDER_2)])
            // An outsider pays A: org 1 only, through the Transfer log.
            .tx(OUTSIDER, TOKEN, vec![transfer(OUTSIDER, ORG_A_MEMBER)]),
    )
    .await;

    assert_eq!(db.count("SELECT count(*) FROM zone_identity.orgs").await, 2);
    assert_eq!(
        db.count("SELECT count(*) FROM zone_identity.members").await,
        2
    );
    assert_eq!(
        db.count("SELECT count(*) FROM zone_identity.readers").await,
        1
    );
    assert_eq!(
        db.count(
            "SELECT count(*) FROM zone_identity.members \
             WHERE account = '0xa1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1' AND org_id = 1 AND added_block = 1"
        )
        .await,
        1
    );

    // org 1: txs 0 and 2 of block 2, with their logs and receipts.
    assert_eq!(db.count("SELECT count(*) FROM org_1.txs").await, 2);
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.txs WHERE idx IN (0, 2)")
            .await,
        2
    );
    assert_eq!(db.count("SELECT count(*) FROM org_1.logs").await, 2);
    assert_eq!(db.count("SELECT count(*) FROM org_1.receipts").await, 2);
    // org 2: tx 0 only.
    assert_eq!(db.count("SELECT count(*) FROM org_2.txs").await, 1);
    assert_eq!(
        db.count("SELECT count(*) FROM org_2.txs WHERE idx = 0")
            .await,
        1
    );
    assert_eq!(db.count("SELECT count(*) FROM org_2.logs").await, 1);
    assert_eq!(db.count("SELECT count(*) FROM org_2.receipts").await, 1);
    // The outsiders' transfer is in no org.
    for org in [1, 2] {
        assert_eq!(
            db.count(&format!("SELECT count(*) FROM org_{org}.txs WHERE idx = 1"))
                .await,
            0
        );
    }
    // Only blocks with a projected tx are copied (the registrar's block 1 is not).
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.blocks WHERE num = 2")
            .await,
        1
    );
    assert_eq!(db.count("SELECT count(*) FROM org_1.blocks").await, 1);
    assert_eq!(
        db.count(
            "SELECT count(*) FROM zone_identity.projection_state WHERE live_through_block = 2"
        )
        .await,
        2
    );

    // Org tables have exactly the public tables' columns.
    assert_eq!(
        db.count(
            "SELECT count(*) FROM ( \
                 (SELECT table_name, column_name, data_type, ordinal_position \
                  FROM information_schema.columns WHERE table_schema = 'public' \
                    AND table_name IN ('blocks', 'txs', 'logs', 'receipts') \
                  EXCEPT SELECT table_name, column_name, data_type, ordinal_position \
                  FROM information_schema.columns WHERE table_schema = 'org_1') \
                 UNION ALL \
                 (SELECT table_name, column_name, data_type, ordinal_position \
                  FROM information_schema.columns WHERE table_schema = 'org_1' \
                    AND table_name IN ('blocks', 'txs', 'logs', 'receipts') \
                  EXCEPT SELECT table_name, column_name, data_type, ordinal_position \
                  FROM information_schema.columns WHERE table_schema = 'public' \
                    AND table_name IN ('blocks', 'txs', 'logs', 'receipts'))) d"
        )
        .await,
        0
    );

    // Rewriting the same block (a repair) leaves one copy of each row.
    db.write(
        &Block::new(2)
            .tx(
                ORG_A_MEMBER,
                TOKEN,
                vec![transfer(ORG_A_MEMBER, ORG_B_MEMBER)],
            )
            .tx(OUTSIDER, TOKEN, vec![transfer(OUTSIDER, OUTSIDER_2)])
            .tx(OUTSIDER, TOKEN, vec![transfer(OUTSIDER, ORG_A_MEMBER)]),
    )
    .await;
    assert_eq!(db.count("SELECT count(*) FROM org_1.txs").await, 2);
    assert_eq!(db.count("SELECT count(*) FROM org_1.logs").await, 2);

    db.drop().await;
}

#[tokio::test]
async fn multi_org_txs_show_each_org_only_its_part() {
    let Some(db) = OrgsDb::new(None).await else {
        return;
    };
    db.write(&genesis_orgs()).await;
    let zero = [0u8; 20];
    db.write(
        &Block::new(2)
            // A batch of deposits sent by the sequencer (no org): org 1's and
            // org 2's members and an outsider.
            .tx(
                SEQUENCER,
                ZONE_INBOX,
                vec![
                    deposit(ORG_A_MEMBER),
                    transfer(zero, ORG_A_MEMBER),
                    deposit(ORG_B_MEMBER),
                    transfer(zero, ORG_B_MEMBER),
                    deposit(OUTSIDER),
                    transfer(zero, OUTSIDER),
                ],
            )
            // Org 1's member pays org 2's member and an outsider.
            .tx(
                ORG_A_MEMBER,
                TOKEN,
                vec![
                    transfer(ORG_A_MEMBER, ORG_B_MEMBER),
                    transfer(ORG_A_MEMBER, OUTSIDER),
                ],
            ),
    )
    .await;

    let (a, b, outsider) = (
        topic_sql(&ORG_A_MEMBER),
        topic_sql(&ORG_B_MEMBER),
        topic_sql(&OUTSIDER),
    );
    let names = |who: &str| format!("(topic1 = {who} OR topic2 = {who} OR topic3 = {who})");

    // The deposit batch: each org gets it redacted, with only its own logs.
    for (org, mine, other) in [(1, &a, &b), (2, &b, &a)] {
        assert_eq!(
            db.count(&format!(
                "SELECT count(*) FROM org_{org}.txs WHERE block_num = 2 AND idx = 0                  AND octet_length(input) = 0 AND calls IS NULL AND call_count = 1                  AND nonce = 0 AND nonce_key = decode(repeat('00', 32), 'hex')                  AND fee_payer IS NULL AND fee_token IS NULL AND gas_used IS NULL                  AND gas_limit = 0 AND value = '0' AND max_fee_per_gas = '0'                  AND \"from\" = decode('{}', 'hex')",
                hex::encode(SEQUENCER)
            ))
            .await,
            1,
            "org {org}: redacted deposit batch"
        );
        let tx0_logs = format!("SELECT count(*) FROM org_{org}.logs WHERE tx_idx = 0");
        assert_eq!(
            db.count(&tx0_logs).await,
            2,
            "org {org}: own deposit + mint"
        );
        assert_eq!(
            db.count(&format!("{tx0_logs} AND {}", names(mine))).await,
            2
        );
        for who in [other, &outsider] {
            assert_eq!(
                db.count(&format!("{tx0_logs} AND {}", names(who))).await,
                0,
                "org {org} must not see another party's deposit"
            );
        }
        assert_eq!(
            db.count(&format!(
                "SELECT count(*) FROM org_{org}.receipts WHERE tx_idx = 0 AND gas_used = 0                  AND cumulative_gas_used = 0 AND fee_payer IS NULL                  AND effective_gas_price IS NULL AND status = 1"
            ))
            .await,
            1
        );
    }

    // Org 1's own payment: whole in org 1, calldata and every log included.
    assert_eq!(
        db.count(
            "SELECT count(*) FROM org_1.txs WHERE idx = 1 AND input = decode('abababab', 'hex')              AND calls IS NOT NULL AND nonce = 8 AND fee_payer IS NOT NULL AND value = '5'"
        )
        .await,
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.logs WHERE tx_idx = 1")
            .await,
        2
    );
    assert_eq!(
        db.count(
            "SELECT count(*) FROM org_1.receipts WHERE tx_idx = 1              AND gas_used = 21000 AND cumulative_gas_used = 21000 AND fee_payer IS NOT NULL"
        )
        .await,
        1
    );
    // ... and redacted in org 2, with only the log paying org 2's member.
    assert_eq!(
        db.count(
            "SELECT count(*) FROM org_2.txs WHERE idx = 1 AND octet_length(input) = 0              AND calls IS NULL AND nonce = 0"
        )
        .await,
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM org_2.logs WHERE tx_idx = 1")
            .await,
        1
    );
    assert_eq!(
        db.count(&format!(
            "SELECT count(*) FROM org_2.logs WHERE tx_idx = 1 AND {}",
            names(&outsider)
        ))
        .await,
        0
    );

    // Blocks carry nothing about zone-wide activity.
    for org in [1, 2] {
        assert_eq!(
            db.count(&format!(
                "SELECT count(*) FROM org_{org}.blocks WHERE num = 2 AND gas_used = 0                  AND gas_limit = 0 AND miner = decode(repeat('00', 20), 'hex')                  AND extra_data IS NULL AND consensus_proposer IS NULL"
            ))
            .await,
            1
        );
    }

    db.drop().await;
}

#[tokio::test]
async fn member_added_backfills_earlier_history_then_projects_live() {
    let Some(db) = OrgsDb::new(None).await else {
        return;
    };
    db.write(&genesis_orgs()).await;
    // Before joining, the late joiner pays an outsider and sends a plain tx.
    db.write(
        &Block::new(2)
            .tx(LATE_JOINER, TOKEN, vec![transfer(LATE_JOINER, OUTSIDER)])
            .tx(OUTSIDER, LATE_JOINER, vec![]),
    )
    .await;
    db.write(&Block::new(3).tx(OUTSIDER, TOKEN, vec![transfer(OUTSIDER, OUTSIDER_2)]))
        .await;
    assert_eq!(db.count("SELECT count(*) FROM org_1.txs").await, 0);

    // Joins org 1 at block 4.
    db.write(&Block::new(4).tx(REGISTRAR, IDENTITY, vec![member_added(LATE_JOINER, 1)]))
        .await;
    assert_eq!(
        db.count("SELECT count(*) FROM zone_org_backfill WHERE org_id = 1 AND target_block = 4")
            .await,
        1
    );
    db.backfill().await;
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.txs WHERE block_num = 2")
            .await,
        2
    );
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.logs WHERE block_num = 2")
            .await,
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.receipts WHERE block_num = 2")
            .await,
        2
    );
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.blocks WHERE num = 2")
            .await,
        1
    );
    // Sent by the joiner: whole. Received from an outsider: redacted.
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.txs WHERE block_num = 2 AND idx = 0 AND octet_length(input) = 4")
            .await,
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.txs WHERE block_num = 2 AND idx = 1 AND octet_length(input) = 0 AND value = '5'")
            .await,
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.blocks WHERE num = 2 AND gas_used = 0 AND extra_data IS NULL")
            .await,
        1
    );
    // Block 3 never named the joiner.
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.txs WHERE block_num = 3")
            .await,
        0
    );
    assert_eq!(db.count("SELECT count(*) FROM org_2.txs").await, 0);

    // Idempotent: replaying the job copies nothing twice.
    db.pool
        .get()
        .await
        .unwrap()
        .execute("UPDATE zone_org_backfill SET pg_through = -1", &[])
        .await
        .unwrap();
    db.backfill().await;
    assert_eq!(db.count("SELECT count(*) FROM org_1.txs").await, 2);

    // Live projection continues after the join.
    db.write(&Block::new(5).tx(LATE_JOINER, TOKEN, vec![transfer(LATE_JOINER, OUTSIDER)]))
        .await;
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.txs WHERE block_num = 5")
            .await,
        1
    );

    // Removal is recorded; projected rows stay, and later rows are not projected.
    db.write(&Block::new(6).tx(REGISTRAR, IDENTITY, vec![member_removed(LATE_JOINER, 1)]))
        .await;
    db.write(&Block::new(7).tx(LATE_JOINER, TOKEN, vec![transfer(LATE_JOINER, OUTSIDER)]))
        .await;
    assert_eq!(
        db.count("SELECT count(*) FROM zone_identity.members WHERE removed_block = 6")
            .await,
        1
    );
    assert_eq!(db.count("SELECT count(*) FROM org_1.txs").await, 3);
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.txs WHERE block_num = 7")
            .await,
        0
    );

    db.drop().await;
}

#[tokio::test]
async fn reorg_rolls_back_projection_and_identity() {
    let Some(db) = OrgsDb::new(None).await else {
        return;
    };
    db.write(&genesis_orgs()).await;
    db.write(&Block::new(2).tx(ORG_A_MEMBER, TOKEN, vec![transfer(ORG_A_MEMBER, OUTSIDER)]))
        .await;
    // Fork A: block 3 adds the late joiner to org 2, block 4 has its tx.
    db.write(
        &Block::new(3)
            .fork(0xa)
            .tx(REGISTRAR, IDENTITY, vec![member_added(LATE_JOINER, 2)])
            .tx(ORG_A_MEMBER, TOKEN, vec![transfer(ORG_A_MEMBER, OUTSIDER)]),
    )
    .await;
    db.write(&Block::new(4).fork(0xa).tx(
        LATE_JOINER,
        TOKEN,
        vec![transfer(LATE_JOINER, OUTSIDER)],
    ))
    .await;
    assert_eq!(db.count("SELECT count(*) FROM org_1.txs").await, 2);
    assert_eq!(db.count("SELECT count(*) FROM org_2.txs").await, 1);
    assert_eq!(
        db.count("SELECT count(*) FROM zone_identity.members").await,
        3
    );

    // Reorg at block 3, as the sync engine handles it.
    db.sinks.delete_from(3).await.unwrap();
    assert_eq!(db.count("SELECT count(*) FROM org_1.txs").await, 1);
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.txs WHERE block_num >= 3")
            .await,
        0
    );
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.blocks WHERE num >= 3")
            .await,
        0
    );
    assert_eq!(db.count("SELECT count(*) FROM org_2.txs").await, 0);
    assert_eq!(
        db.count("SELECT count(*) FROM zone_identity.members").await,
        2
    );
    assert_eq!(
        db.count("SELECT count(*) FROM zone_identity_events WHERE block_num >= 3")
            .await,
        0
    );
    assert_eq!(
        db.count(
            "SELECT count(*) FROM zone_org_backfill \
             WHERE account = '0xd1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1'"
        )
        .await,
        0
    );
    assert_eq!(
        db.count(
            "SELECT count(*) FROM zone_identity.projection_state WHERE live_through_block > 2"
        )
        .await,
        0
    );

    // Fork B: the joiner goes to org 1 instead.
    db.write(
        &Block::new(3)
            .fork(0xb)
            .tx(REGISTRAR, IDENTITY, vec![member_added(LATE_JOINER, 1)]),
    )
    .await;
    db.write(&Block::new(4).fork(0xb).tx(
        LATE_JOINER,
        TOKEN,
        vec![transfer(LATE_JOINER, OUTSIDER)],
    ))
    .await;
    db.backfill().await;
    assert_eq!(
        db.count("SELECT count(*) FROM zone_identity.members WHERE org_id = 1")
            .await,
        2
    );
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.txs WHERE block_num = 4")
            .await,
        1
    );
    assert_eq!(db.count("SELECT count(*) FROM org_2.txs").await, 0);

    db.drop().await;
}

#[tokio::test]
async fn identity_events_written_out_of_order_converge() {
    let Some(db) = OrgsDb::new(None).await else {
        return;
    };
    // Gap-fill writes a later block before the block creating the org.
    db.write(&Block::new(5).tx(ORG_A_MEMBER, TOKEN, vec![transfer(ORG_A_MEMBER, OUTSIDER)]))
        .await;
    assert_eq!(db.count("SELECT count(*) FROM zone_identity.orgs").await, 0);
    db.write(&genesis_orgs()).await;
    db.backfill().await;
    assert_eq!(db.count("SELECT count(*) FROM zone_identity.orgs").await, 2);
    assert_eq!(
        db.count("SELECT count(*) FROM org_1.txs WHERE block_num = 5")
            .await,
        1
    );

    // A restart re-imports identity events from stored logs without changes.
    db.orgs.init(&db.pool).await.unwrap();
    assert_eq!(
        db.count("SELECT count(*) FROM zone_identity.members").await,
        2
    );
    assert_eq!(db.count("SELECT count(*) FROM org_1.txs").await, 1);

    db.drop().await;
}

/// Error code of a statement run as the session's current role.
async fn sql_error(client: &tokio_postgres::Client, sql: &str) -> Option<String> {
    client.simple_query(sql).await.err().map(|e| {
        e.code()
            .map_or_else(|| e.to_string(), |c| c.code().to_string())
    })
}

#[tokio::test]
async fn org_role_reads_only_its_own_schema() {
    let Some(db) = OrgsDb::new(None).await else {
        return;
    };
    db.write(&genesis_orgs()).await;
    db.write(&Block::new(2).tx(
        ORG_A_MEMBER,
        TOKEN,
        vec![transfer(ORG_A_MEMBER, ORG_B_MEMBER)],
    ))
    .await;

    let role_1 = db.role(1);
    let (client, conn) = tokio_postgres::connect(&db.url, NoTls).await.unwrap();
    tokio::spawn(conn);

    // Role attributes: no login (tidx switches to it per request), no password, no inherited
    // privileges, search_path pinned to the org schema.
    let row = client
        .query_one(
            "SELECT r.rolcanlogin, r.rolinherit, r.rolsuper, r.rolcreaterole, \
                    a.rolpassword IS NULL, array_to_string(r.rolconfig, ',') \
             FROM pg_roles r JOIN pg_authid a ON a.oid = r.oid WHERE r.rolname = $1",
            &[&role_1],
        )
        .await
        .unwrap();
    assert!(!row.get::<_, bool>(0), "org roles never log in");
    assert!(!row.get::<_, bool>(1));
    assert!(!row.get::<_, bool>(2));
    assert!(!row.get::<_, bool>(3));
    assert!(row.get::<_, bool>(4));
    assert_eq!(row.get::<_, String>(5), "search_path=org_1");

    client
        .batch_execute(&format!("SET ROLE \"{role_1}\""))
        .await
        .unwrap();
    let own: i64 = client
        .query_one("SELECT count(*) FROM org_1.txs", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(own, 1);
    for sql in [
        "SELECT count(*) FROM org_2.txs",
        "SELECT count(*) FROM org_2.logs",
        "SELECT count(*) FROM public.txs",
        "SELECT count(*) FROM public.logs",
        "SELECT count(*) FROM public.blocks",
        "SELECT count(*) FROM public.sync_state",
        "SELECT count(*) FROM zone_identity.members",
        "SELECT count(*) FROM zone_identity_events",
        "INSERT INTO org_1.blocks SELECT * FROM org_1.blocks",
        "DELETE FROM org_1.txs",
        "CREATE TABLE org_1.x (a int)",
    ] {
        assert_eq!(
            sql_error(&client, sql).await.as_deref(),
            Some("42501"),
            "{role_1} must be denied: {sql}"
        );
    }
    client.batch_execute("RESET ROLE").await.unwrap();

    // The identity reader sees zone_identity and nothing else.
    client
        .batch_execute(&format!("SET ROLE \"{}\"", db.orgs.identity_role()))
        .await
        .unwrap();
    let members: i64 = client
        .query_one("SELECT count(*) FROM zone_identity.members", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(members, 2);
    for sql in [
        "SELECT count(*) FROM org_1.txs",
        "SELECT count(*) FROM public.txs",
    ] {
        assert_eq!(
            sql_error(&client, sql).await.as_deref(),
            Some("42501"),
            "{sql}"
        );
    }
    client.batch_execute("RESET ROLE").await.unwrap();

    // The serving path: a non-superuser login granted the org role the way provisioning
    // grants it (SET, never INHERIT) reads nothing until a request confines its transaction
    // with tidx's own tenant session statements, and then only that org's schema.
    let serve = format!(
        "tidx_serve_test_{}",
        db.db_name.trim_start_matches("tidx_orgs_")
    );
    client
        .batch_execute(&format!(
            "CREATE ROLE \"{serve}\" LOGIN PASSWORD 'serve-test'; \
             GRANT \"{role_1}\" TO \"{serve}\" WITH INHERIT FALSE, SET TRUE; \
             GRANT USAGE ON SCHEMA zone_identity TO \"{serve}\"; \
             GRANT EXECUTE ON FUNCTION zone_identity.assert_reader(BIGINT, TEXT) TO \"{serve}\";"
        ))
        .await
        .unwrap();
    let mut login = url::Url::parse(&db.url).unwrap();
    login.set_username(&serve).unwrap();
    login.set_password(Some("serve-test")).unwrap();
    match tokio_postgres::connect(login.as_str(), NoTls).await {
        Ok((mut reader, conn)) => {
            tokio::spawn(conn);
            assert_eq!(
                sql_error(&reader, "SELECT count(*) FROM org_1.txs")
                    .await
                    .as_deref(),
                Some("42501"),
                "membership must not be inherited"
            );
            let slug = db.chain.slug();
            let tenant = |org: i64, reader: [u8; 20]| tidx::api::tenant_auth::Tenant {
                org,
                subject: "key_test".into(),
                reader: format!("0x{}", hex::encode(reader)),
            };
            let tenant_1 = tenant(1, [0xab; 20]);
            let tenant_2 = tenant(2, [0xab; 20]);
            // A reader ZoneIdentity does not allow for the org is refused before any read.
            for refused in [tenant(1, [0xcd; 20]), tenant_2.clone()] {
                let tx = reader.transaction().await.unwrap();
                let setup = tidx::api::tenant_auth::session_setup(&slug, &refused);
                tx.batch_execute(&setup[0]).await.unwrap();
                let code = tx
                    .batch_execute(&setup[1])
                    .await
                    .err()
                    .and_then(|e| e.code().map(|c| c.code().to_owned()));
                assert_eq!(code.as_deref(), Some("42501"), "{refused:?}");
                tx.rollback().await.ok();
            }
            let tx = reader.transaction().await.unwrap();
            for stmt in tidx::api::tenant_auth::session_setup(&slug, &tenant_1) {
                tx.batch_execute(&stmt).await.unwrap();
            }
            let n: i64 = tx
                .query_one("SELECT count(*) FROM txs", &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(n, 1, "unqualified names resolve to the org's own tables");
            tx.rollback().await.unwrap();
            for sql in [
                "SELECT count(*) FROM org_2.txs",
                "SELECT count(*) FROM public.txs",
                "DELETE FROM org_1.txs",
            ] {
                let tx = reader.transaction().await.unwrap();
                for stmt in tidx::api::tenant_auth::session_setup(&slug, &tenant_1) {
                    tx.batch_execute(&stmt).await.unwrap();
                }
                let code = tx
                    .batch_execute(sql)
                    .await
                    .err()
                    .and_then(|e| e.code().map(|c| c.code().to_owned()));
                assert!(
                    matches!(code.as_deref(), Some("42501" | "25006")),
                    "{sql}: {code:?}"
                );
                tx.rollback().await.ok();
            }
            // Another org's role is out of reach.
            let tx = reader.transaction().await.unwrap();
            let other = tidx::api::tenant_auth::session_setup(&slug, &tenant_2);
            tx.batch_execute(&other[0]).await.unwrap();
            assert!(
                tx.batch_execute(&other[1]).await.is_err(),
                "no SET to an org role not granted"
            );
            tx.rollback().await.ok();
        }
        Err(e) => {
            println!("login as {serve} refused by this server ({e}); checked with SET ROLE only");
        }
    }
    client
        .batch_execute(&format!(
            "DROP OWNED BY \"{serve}\"; DROP ROLE \"{serve}\";"
        ))
        .await
        .ok();

    db.drop().await;
}

#[tokio::test]
async fn projects_into_clickhouse_org_databases() {
    let ch_url = std::env::var("CLICKHOUSE_URL").unwrap_or_else(|_| "http://localhost:8123".into());
    let ch_test = common::clickhouse::TestClickHouse::new("default").unwrap();
    if ch_test.query_raw("SELECT 1").await.is_err() {
        common::skip("ClickHouse unreachable");
        return;
    }
    let database = format!("tidx_orgs_{:08x}", rand::random::<u32>());
    let ch = ClickHouseSink::new(&ch_url, &database, None, None).unwrap();
    ch.ensure_schema_only().await.unwrap();

    let Some(db) = OrgsDb::new(Some(ch)).await else {
        return;
    };
    db.write(&genesis_orgs()).await;
    db.write(
        &Block::new(2)
            .tx(
                ORG_A_MEMBER,
                TOKEN,
                vec![transfer(ORG_A_MEMBER, ORG_B_MEMBER)],
            )
            .tx(OUTSIDER, TOKEN, vec![transfer(OUTSIDER, OUTSIDER_2)])
            .tx(LATE_JOINER, TOKEN, vec![transfer(LATE_JOINER, OUTSIDER)]),
    )
    .await;
    db.write(&Block::new(3).tx(REGISTRAR, IDENTITY, vec![member_added(LATE_JOINER, 1)]))
        .await;
    db.backfill().await;

    let count = |sql: String| {
        let ch_test = &ch_test;
        async move { ch_test.query_raw(&sql).await.unwrap().trim().to_string() }
    };
    let org1 = format!("{database}_org_1");
    let org2 = format!("{database}_org_2");
    // Org 1: A's transfer live, and the late joiner's block-2 tx by backfill.
    assert_eq!(
        count(format!("SELECT count() FROM {org1}.txs FINAL")).await,
        "2"
    );
    assert_eq!(
        count(format!("SELECT count() FROM {org1}.logs FINAL")).await,
        "2"
    );
    assert_eq!(
        count(format!("SELECT count() FROM {org1}.receipts FINAL")).await,
        "2"
    );
    assert_eq!(
        count(format!("SELECT count() FROM {org1}.blocks FINAL")).await,
        "1"
    );
    assert_eq!(
        count(format!("SELECT count() FROM {org2}.txs FINAL")).await,
        "1"
    );
    assert_eq!(
        count(format!(
            "SELECT count() FROM {org1}.txs FINAL WHERE idx = 1"
        ))
        .await,
        "0"
    );
    assert_eq!(
        count(format!(
            "SELECT input FROM {org1}.txs FINAL WHERE block_num = 2 AND idx = 0"
        ))
        .await,
        "0xabababab"
    );
    assert_eq!(
        count(format!(
            "SELECT input FROM {org2}.txs FINAL WHERE block_num = 2 AND idx = 0"
        ))
        .await,
        "0x"
    );
    assert_eq!(
        count(format!(
            "SELECT gas_used FROM {org1}.blocks FINAL WHERE num = 2"
        ))
        .await,
        "0"
    );

    // Certificate user with SELECT on its own database only.
    let user = db.role(1);
    let auth = count(format!(
        "SELECT auth_type[1] FROM system.users WHERE name = '{user}'"
    ))
    .await;
    assert_eq!(auth, "ssl_certificate");
    let grants = count(format!("SHOW GRANTS FOR {user}")).await;
    assert!(
        grants.contains(&format!("GRANT SELECT ON {org1}.* TO {user}")),
        "{grants}"
    );
    assert!(!grants.contains(&org2), "{grants}");

    // Reorg removes rows from the org databases too.
    db.sinks.delete_from(2).await.unwrap();
    assert_eq!(count(format!("SELECT count() FROM {org1}.txs")).await, "0");

    for org in [1, 2] {
        ch_test
            .query_raw(&format!("DROP USER IF EXISTS {}", db.role(org)))
            .await
            .unwrap();
        ch_test
            .query_raw(&format!(
                "DROP DATABASE IF EXISTS {database}_org_{org} SYNC"
            ))
            .await
            .unwrap();
    }
    ch_test
        .query_raw(&format!("DROP DATABASE IF EXISTS {database} SYNC"))
        .await
        .unwrap();
    db.drop().await;
}

/// With sealing (a dev OpenBao at `TIDX_TEST_BAO_ADDR` with Transit at `tidx-org-keys`): org
/// copies hold per-org tokens, never the address; each org's book seals it under its own key;
/// the full-zone copy is unchanged.
#[tokio::test]
async fn sealed_org_copies_hold_per_org_tokens() {
    let (Ok(addr), Ok(root)) = (
        std::env::var("TIDX_TEST_BAO_ADDR"),
        std::env::var("TIDX_TEST_BAO_TOKEN"),
    ) else {
        common::skip("TIDX_TEST_BAO_ADDR not set");
        return;
    };
    use tidx::sync::org_seal::{OrgSealer, Transit};
    let prefix = format!("tidx-orgs-test-{:08x}-", rand::random::<u32>());
    let transit = Transit::with_token(reqwest::Client::new(), &addr, "tidx-org-keys", &root);
    let sealer = OrgSealer::with_transit(
        tidx::address_rules::AddressRules::with_defaults(),
        transit,
        prefix.clone(),
    );
    let Some(db) = OrgsDb::new_with(None, Some(sealer)).await else {
        return;
    };
    db.write(&genesis_orgs()).await;
    db.write(&Block::new(2).tx(
        ORG_A_MEMBER,
        TOKEN,
        vec![transfer(ORG_A_MEMBER, ORG_B_MEMBER)],
    ))
    .await;

    let conn = db.pool.get().await.unwrap();
    let a = ORG_A_MEMBER.to_vec();
    let public_from: Vec<u8> = conn
        .query_one("SELECT \"from\" FROM public.txs WHERE block_num = 2", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(public_from, a, "the full-zone copy keeps the address");
    let org1_from: Vec<u8> = conn
        .query_one("SELECT \"from\" FROM org_1.txs WHERE block_num = 2", &[])
        .await
        .unwrap()
        .get(0);
    assert_ne!(org1_from, a, "org 1 stores a token");
    // No org table holds A's address anywhere: not in txs, receipts or log topics.
    for schema in ["org_1", "org_2"] {
        let leaked: i64 = conn
            .query_one(
                &format!(
                    "SELECT (SELECT count(*) FROM {schema}.txs WHERE \"from\" = $1 OR \"to\" = $1) \
                          + (SELECT count(*) FROM {schema}.receipts WHERE \"from\" = $1) \
                          + (SELECT count(*) FROM {schema}.logs WHERE substring(topic1 from 13) = $1 OR substring(topic2 from 13) = $1)"
                ),
                &[&a],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(leaked, 0, "{schema} holds the plaintext address");
    }
    // The transfer's log in org 2 names A by org 2's token, which differs from org 1's.
    let org2_topic1: Vec<u8> = conn
        .query_one("SELECT topic1 FROM org_2.logs WHERE block_num = 2", &[])
        .await
        .unwrap()
        .get(0);
    assert_ne!(
        org2_topic1[12..].to_vec(),
        org1_from,
        "orgs' tokens don't join"
    );
    // Org 1's book opens to A with org 1's key, and only with it.
    let sealed: String = conn
        .query_one(
            "SELECT sealed FROM org_1.address_book WHERE token = $1",
            &[&org1_from],
        )
        .await
        .unwrap()
        .get(0);
    let reader = Transit::with_token(reqwest::Client::new(), &addr, "tidx-org-keys", &root);
    let opened = reader
        .decrypt(&format!("{prefix}org-1"), &[sealed.as_str()])
        .await
        .unwrap();
    assert_eq!(opened[0], a);
    assert!(
        reader
            .decrypt(&format!("{prefix}org-2"), &[sealed.as_str()])
            .await
            .is_err()
    );
    // The org role reads its own book.
    let role = db.role(1);
    let readable: i64 = {
        let mut c = db.pool.get().await.unwrap();
        let t = c.transaction().await.unwrap();
        t.batch_execute(&format!("SET LOCAL ROLE \"{role}\""))
            .await
            .unwrap();
        t.query_one("SELECT count(*) FROM org_1.address_book", &[])
            .await
            .unwrap()
            .get(0)
    };
    assert!(readable >= 1);
    db.drop().await;
}
