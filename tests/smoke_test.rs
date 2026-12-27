mod common;

use common::tempo::TempoNode;
use common::testdb::TestDb;

use serial_test::serial;
use tidx::db::ThrottledPool;
use tidx::query::EventSignature;
use tidx::sync::engine::SyncEngine;
use tidx::sync::sink::SinkSet;
use tidx::sync::writer::{
    detect_all_gaps, detect_gaps, get_block_hash, load_sync_state, save_sync_state,
    update_synced_num, update_tip_num,
};
use tidx::types::SyncState;

#[tokio::test]
#[serial(db)]
async fn test_sync_single_block() {
    let tempo = TempoNode::from_env();
    tempo.wait_for_ready().await.expect("Tempo node not ready");

    let db = TestDb::empty().await;
    db.truncate_all().await;

    // Wait for block 5
    let target_block = 5u64;
    tempo
        .wait_for_block(target_block)
        .await
        .expect("Block not reached");

    let sinks = SinkSet::new(db.pool.clone());
    let engine = SyncEngine::new(
        ThrottledPool::from_pool(db.pool.clone()),
        sinks,
        &tempo.rpc_url,
    )
    .await
    .expect("Failed to create sync engine");

    engine
        .sync_block(target_block)
        .await
        .expect("Failed to sync block");

    // Verify block exists
    let conn = db.pool.get().await.expect("Failed to get connection");
    let block = conn
        .query_one(
            "SELECT num, timestamp_ms FROM blocks WHERE num = $1",
            &[&(target_block as i64)],
        )
        .await
        .expect("Failed to query block");

    assert_eq!(block.get::<_, i64>(0), target_block as i64);
}

#[tokio::test]
#[serial(db)]
async fn test_sync_state_persisted() {
    let tempo = TempoNode::from_env();
    tempo.wait_for_ready().await.expect("Tempo node not ready");

    let db = TestDb::empty().await;
    db.truncate_all().await;

    tempo
        .wait_for_block(10)
        .await
        .expect("Block 10 not reached");

    let sinks = SinkSet::new(db.pool.clone());
    let engine = SyncEngine::new(
        ThrottledPool::from_pool(db.pool.clone()),
        sinks,
        &tempo.rpc_url,
    )
    .await
    .expect("Failed to create sync engine");

    engine.sync_block(10).await.expect("Failed to sync block");

    let chain_id = tempo.chain_id().await.expect("Failed to get chain ID");

    let conn = db.pool.get().await.expect("Failed to get connection");
    let state = conn
        .query_one(
            "SELECT chain_id, head_num, synced_num FROM sync_state WHERE chain_id = $1",
            &[&(chain_id as i64)],
        )
        .await
        .expect("Failed to query sync state");

    assert_eq!(state.get::<_, i64>(0), chain_id as i64);
    assert_eq!(state.get::<_, i64>(1), 10);
    assert_eq!(state.get::<_, i64>(2), 10);
}

#[tokio::test]
#[serial(db)]
async fn test_sync_block_range() {
    let tempo = TempoNode::from_env();
    tempo.wait_for_ready().await.expect("Tempo node not ready");

    let db = TestDb::empty().await;
    db.truncate_all().await;

    tempo
        .wait_for_block(20)
        .await
        .expect("Block 20 not reached");

    let sinks = SinkSet::new(db.pool.clone());
    let engine = SyncEngine::new(
        ThrottledPool::from_pool(db.pool.clone()),
        sinks,
        &tempo.rpc_url,
    )
    .await
    .expect("Failed to create sync engine");

    // Sync blocks 1-20
    for block_num in 1..=20 {
        engine
            .sync_block(block_num)
            .await
            .unwrap_or_else(|_| panic!("Failed to sync block {block_num}"));
    }

    // Verify all 20 blocks in range exist
    let conn = db.pool.get().await.expect("Failed to get connection");
    let count: i64 = conn
        .query_one(
            "SELECT COUNT(DISTINCT num) FROM blocks WHERE num BETWEEN 1 AND 20",
            &[],
        )
        .await
        .expect("Failed to count blocks")
        .get(0);

    assert_eq!(count, 20);
}

#[tokio::test]
#[serial(db)]
async fn test_sync_logs() {
    let tempo = TempoNode::from_env();
    tempo.wait_for_ready().await.expect("Tempo node not ready");

    let db = TestDb::empty().await;
    db.truncate_all().await;

    // Wait for enough blocks that bench service has generated some txs with logs
    tempo
        .wait_for_block(50)
        .await
        .expect("Block 50 not reached");

    let sinks = SinkSet::new(db.pool.clone());
    let engine = SyncEngine::new(
        ThrottledPool::from_pool(db.pool.clone()),
        sinks,
        &tempo.rpc_url,
    )
    .await
    .expect("Failed to create sync engine");

    // Sync blocks 1-50
    for block_num in 1..=50 {
        engine
            .sync_block(block_num)
            .await
            .unwrap_or_else(|_| panic!("Failed to sync block {block_num}"));
    }

    let conn = db.pool.get().await.expect("Failed to get connection");

    // Verify logs were synced (bench generates TIP-20/ERC-20 transfers which emit logs)
    let log_count: i64 = conn
        .query_one("SELECT COUNT(*) FROM logs", &[])
        .await
        .expect("Failed to count logs")
        .get(0);

    // Log count may be 0 if bench isn't running - that's OK, we're testing the sync mechanism
    println!("Synced {log_count} logs from blocks 1-50");

    // If we have logs in our range, verify structure is correct
    if log_count > 0 {
        let log = conn
            .query_opt(
                "SELECT block_num, log_idx, tx_idx, address, tx_hash FROM logs WHERE block_num BETWEEN 1 AND 50 LIMIT 1",
                &[],
            )
            .await
            .expect("Failed to query log");

        if let Some(log) = log {
            let address: Vec<u8> = log.get(3);
            let tx_hash: Vec<u8> = log.get(4);

            assert_eq!(address.len(), 20, "Address should be 20 bytes");
            assert_eq!(tx_hash.len(), 32, "Tx hash should be 32 bytes");
        }
    }
}

// ============================================================================
// Seeded data tests - all tests auto-seed via TestDb::new()
// ============================================================================

#[tokio::test]
#[serial(db)]
async fn test_seeded_tx_variance() {
    let db = TestDb::new().await;

    let conn = db.pool.get().await.expect("Failed to get connection");

    // Check tx type distribution (should have multiple types)
    let types: Vec<(i16, i64)> = conn
        .query(
            "SELECT type, COUNT(*) as cnt FROM txs GROUP BY type ORDER BY cnt DESC",
            &[],
        )
        .await
        .expect("Failed to query tx types")
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();

    println!("Transaction types: {types:?}");

    // Early testnet blocks may have no transactions - just log stats
    if types.is_empty() {
        println!("No transactions found - early testnet blocks may be empty");
        return;
    }

    // Check call_count distribution (multicalls should have call_count > 1)
    let multicalls: i64 = conn
        .query_one("SELECT COUNT(*) FROM txs WHERE call_count > 1", &[])
        .await
        .expect("Failed to count multicalls")
        .get(0);

    println!("Multicall txs: {multicalls}");

    // Check address diversity
    let unique_froms: i64 = conn
        .query_one("SELECT COUNT(DISTINCT \"from\") FROM txs", &[])
        .await
        .expect("Failed to count unique froms")
        .get(0);

    let unique_tos: i64 = conn
        .query_one(
            "SELECT COUNT(DISTINCT \"to\") FROM txs WHERE \"to\" IS NOT NULL",
            &[],
        )
        .await
        .expect("Failed to count unique tos")
        .get(0);

    println!("Unique from addresses: {unique_froms}, unique to addresses: {unique_tos}");
    assert!(unique_froms >= 1, "Expected at least one from address");
}

#[tokio::test]
#[serial(db)]
async fn test_seeded_log_variance() {
    let db = TestDb::new().await;

    let conn = db.pool.get().await.expect("Failed to get connection");

    let log_count = db.log_count().await;
    println!("Total logs: {log_count}");

    // Check selector diversity (different event types)
    let unique_selectors: i64 = conn
        .query_one(
            "SELECT COUNT(DISTINCT selector) FROM logs WHERE selector IS NOT NULL",
            &[],
        )
        .await
        .expect("Failed to count selectors")
        .get(0);

    println!("Unique event selectors: {unique_selectors}");
    // May be 0 if no logs yet - just print stats
}

#[tokio::test]
#[serial(db)]
async fn test_seeded_data_stats() {
    let db = TestDb::new().await;

    let conn = db.pool.get().await.expect("Failed to get connection");

    let blocks = db.block_count().await;
    let txs = db.tx_count().await;
    let logs = db.log_count().await;

    println!("=== Seeded Data Stats ===");
    println!("Blocks: {blocks}");
    println!("Transactions: {txs}");
    println!("Logs: {logs}");

    if blocks == 0 {
        println!("No blocks found - Tempo node may not be seeding data");
        return;
    }

    println!("Avg txs/block: {:.1}", txs as f64 / blocks as f64);
    if txs > 0 {
        println!("Avg logs/tx: {:.1}", logs as f64 / txs as f64);
    }

    // Time range
    let time_range = conn
        .query_one("SELECT MIN(timestamp), MAX(timestamp) FROM blocks", &[])
        .await
        .expect("Failed to get time range");

    let min_ts: chrono::DateTime<chrono::Utc> = time_range.get(0);
    let max_ts: chrono::DateTime<chrono::Utc> = time_range.get(1);
    println!("Time range: {min_ts} to {max_ts}");

    // Early testnet blocks may have no transactions - just log stats
    if txs == 0 {
        println!("No transactions found - early testnet blocks may be empty");
    }
}

// ============================================================================
// Phase 3: Chain consistency tests
// ============================================================================

#[tokio::test]
#[serial(db)]
async fn test_parent_hash_validation() {
    let tempo = TempoNode::from_env();
    tempo.wait_for_ready().await.expect("Tempo node not ready");

    let db = TestDb::empty().await;
    db.truncate_all().await;

    tempo
        .wait_for_block(10)
        .await
        .expect("Block 10 not reached");

    let sinks = SinkSet::new(db.pool.clone());
    let engine = SyncEngine::new(
        ThrottledPool::from_pool(db.pool.clone()),
        sinks,
        &tempo.rpc_url,
    )
    .await
    .expect("Failed to create sync engine");

    // Sync blocks 1-10 sequentially
    for block_num in 1..=10 {
        engine
            .sync_block(block_num)
            .await
            .unwrap_or_else(|_| panic!("Failed to sync block {block_num}"));
    }

    // Verify parent hash chain is valid for blocks 1-10
    let conn = db.pool.get().await.expect("Failed to get connection");
    let chain_breaks: i64 = conn
        .query_one(
            r#"
            WITH chained AS (
                SELECT num, hash, parent_hash,
                       LAG(hash) OVER (ORDER BY num) as expected_parent
                FROM blocks
                WHERE num BETWEEN 1 AND 10
            )
            SELECT COUNT(*) FROM chained
            WHERE num > 1
              AND parent_hash != expected_parent
            "#,
            &[],
        )
        .await
        .expect("Failed to check chain")
        .get(0);

    assert_eq!(
        chain_breaks, 0,
        "Parent hash chain should be valid for blocks 1-10"
    );
}

#[tokio::test]
#[serial(db)]
async fn test_get_block_hash() {
    let db = TestDb::new().await;

    // Get hash of a block we know exists
    let conn = db.pool.get().await.expect("Failed to get connection");
    let first_block: i64 = conn
        .query_one("SELECT MIN(num) FROM blocks", &[])
        .await
        .expect("Failed to get min block")
        .get(0);

    let hash = get_block_hash(&db.pool, first_block as u64)
        .await
        .expect("Failed to get block hash");

    assert!(hash.is_some(), "Should find hash for existing block");
    assert_eq!(hash.unwrap().len(), 32, "Block hash should be 32 bytes");

    // Non-existent block should return None
    let missing = get_block_hash(&db.pool, 999_999_999)
        .await
        .expect("Failed to query missing block");

    assert!(missing.is_none(), "Should return None for missing block");
}

#[tokio::test]
#[serial(db)]
async fn test_gap_detection() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    let conn = db.pool.get().await.expect("Failed to get connection");

    // Insert blocks with a gap: 1, 2, 3, 5, 6 (missing 4)
    for num in [1i64, 2, 3, 5, 6] {
        conn.execute(
            r#"INSERT INTO blocks (num, hash, parent_hash, timestamp, timestamp_ms, gas_limit, gas_used, miner)
               VALUES ($1, $2, $3, NOW(), $4, 1000000, 100000, $5)"#,
            &[
                &num,
                &vec![num as u8; 32],
                &vec![(num - 1) as u8; 32],
                &(num * 1000),
                &vec![0u8; 20],
            ],
        )
        .await
        .expect("Failed to insert block");
    }

    let gaps = detect_gaps(&db.pool, u64::MAX)
        .await
        .expect("Failed to detect gaps");

    assert_eq!(gaps.len(), 1, "Should detect one gap");
    assert_eq!(gaps[0], (4, 4), "Gap should be block 4");
}

#[tokio::test]
#[serial(db)]
async fn test_gap_detection_multiple_gaps() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    let conn = db.pool.get().await.expect("Failed to get connection");

    // Insert blocks with multiple gaps: 1, 2, 5, 6, 10 (missing 3-4, 7-9)
    for num in [1i64, 2, 5, 6, 10] {
        conn.execute(
            r#"INSERT INTO blocks (num, hash, parent_hash, timestamp, timestamp_ms, gas_limit, gas_used, miner)
               VALUES ($1, $2, $3, NOW(), $4, 1000000, 100000, $5)"#,
            &[
                &num,
                &vec![num as u8; 32],
                &vec![(num - 1) as u8; 32],
                &(num * 1000),
                &vec![0u8; 20],
            ],
        )
        .await
        .expect("Failed to insert block");
    }

    let gaps = detect_gaps(&db.pool, u64::MAX)
        .await
        .expect("Failed to detect gaps");

    assert_eq!(gaps.len(), 2, "Should detect two gaps");
    assert_eq!(gaps[0], (3, 4), "First gap should be blocks 3-4");
    assert_eq!(gaps[1], (7, 9), "Second gap should be blocks 7-9");
}

#[tokio::test]
#[serial(db)]
async fn test_gap_detection_empty_table() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    // Empty table should have no gaps
    let gaps = detect_gaps(&db.pool, u64::MAX)
        .await
        .expect("Failed to detect gaps");

    assert!(gaps.is_empty(), "Empty table should have no gaps");
}

// ============================================================================
// Sync state tests (tip_num, synced_num, realtime/gap-fill architecture)
// ============================================================================

#[tokio::test]
#[serial(db)]
async fn test_sync_state_tip_num_and_synced_num() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    let chain_id = 12345u64;

    // Initially no state
    let state = load_sync_state(&db.pool, chain_id)
        .await
        .expect("Failed to load");
    assert!(state.is_none(), "Should have no state initially");

    // Update tip_num (simulates realtime sync)
    update_tip_num(&db.pool, chain_id, 100, 105)
        .await
        .expect("Failed to update tip_num");

    let state = load_sync_state(&db.pool, chain_id)
        .await
        .expect("Failed to load")
        .unwrap();
    assert_eq!(state.tip_num, 100, "tip_num should be 100");
    assert_eq!(state.head_num, 105, "head_num should be 105");
    assert_eq!(state.synced_num, 0, "synced_num should start at 0");

    // Update synced_num (simulates gap-fill catching up)
    update_synced_num(&db.pool, chain_id, 50)
        .await
        .expect("Failed to update synced_num");

    let state = load_sync_state(&db.pool, chain_id)
        .await
        .expect("Failed to load")
        .unwrap();
    assert_eq!(state.tip_num, 100, "tip_num should still be 100");
    assert_eq!(state.synced_num, 50, "synced_num should be 50");

    // Update tip_num again (realtime advances)
    update_tip_num(&db.pool, chain_id, 150, 155)
        .await
        .expect("Failed to update tip_num");

    let state = load_sync_state(&db.pool, chain_id)
        .await
        .expect("Failed to load")
        .unwrap();
    assert_eq!(state.tip_num, 150, "tip_num should advance to 150");
    assert_eq!(state.synced_num, 50, "synced_num should still be 50");

    // Gap-fill catches up completely
    update_synced_num(&db.pool, chain_id, 150)
        .await
        .expect("Failed to update synced_num");

    let state = load_sync_state(&db.pool, chain_id)
        .await
        .expect("Failed to load")
        .unwrap();
    assert_eq!(state.tip_num, 150, "tip_num should be 150");
    assert_eq!(state.synced_num, 150, "synced_num should catch up to 150");
}

#[tokio::test]
#[serial(db)]
async fn test_sync_state_only_increases() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    let chain_id = 99999u64;

    // Set initial state
    update_tip_num(&db.pool, chain_id, 100, 100)
        .await
        .expect("Failed");
    update_synced_num(&db.pool, chain_id, 50)
        .await
        .expect("Failed");

    // Try to set lower values - should be ignored (GREATEST in SQL)
    update_tip_num(&db.pool, chain_id, 80, 80)
        .await
        .expect("Failed");
    update_synced_num(&db.pool, chain_id, 30)
        .await
        .expect("Failed");

    let state = load_sync_state(&db.pool, chain_id)
        .await
        .expect("Failed to load")
        .unwrap();
    assert_eq!(state.tip_num, 100, "tip_num should not decrease");
    assert_eq!(state.synced_num, 50, "synced_num should not decrease");
    assert_eq!(state.head_num, 100, "head_num should not decrease");
}

#[tokio::test]
#[serial(db)]
async fn test_sync_state_save_and_load() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    let chain_id = 77777u64;

    let state = SyncState {
        chain_id,
        head_num: 1000,
        synced_num: 800,
        tip_num: 950,
        backfill_num: Some(100),
        sync_rate: None,
        started_at: Some(chrono::Utc::now()),
        pruned_below: 0,
    };

    save_sync_state(&db.pool, &state)
        .await
        .expect("Failed to save");

    let loaded = load_sync_state(&db.pool, chain_id)
        .await
        .expect("Failed to load")
        .unwrap();
    assert_eq!(loaded.chain_id, chain_id);
    assert_eq!(loaded.head_num, 1000);
    assert_eq!(loaded.synced_num, 800);
    assert_eq!(loaded.tip_num, 950);
    assert_eq!(loaded.backfill_num, Some(100));
}

#[tokio::test]
#[serial(db)]
async fn test_sync_state_methods() {
    let state = SyncState {
        chain_id: 1,
        head_num: 1000,
        synced_num: 800,
        tip_num: 950,
        backfill_num: Some(100),
        sync_rate: None,
        started_at: None,
        pruned_below: 0,
    };

    // Test backfill methods
    assert!(
        !state.backfill_complete(),
        "Backfill not complete when backfill_num > 0"
    );
    assert!(
        state.backfill_started(),
        "Backfill started when backfill_num is Some"
    );
    assert_eq!(state.backfill_remaining(), 99, "blocks 1..=99 remain");

    // Test indexed range
    let (low, high) = state.indexed_range();
    assert_eq!(low, 100, "Low should be backfill_num");
    assert_eq!(high, 950, "High should be tip_num");

    // Test total indexed
    assert_eq!(state.total_indexed(), 851, "Total indexed = 950 - 100 + 1");

    // Complete backfill
    let complete = SyncState {
        backfill_num: Some(0),
        ..state.clone()
    };
    assert!(
        complete.backfill_complete(),
        "Backfill complete when backfill_num = 0"
    );
    assert_eq!(complete.backfill_remaining(), 0);
}

#[tokio::test]
#[serial(db)]
async fn test_gap_fill_scenario_multiple_restarts() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    let conn = db.pool.get().await.expect("Failed to get connection");

    // Simulate: indexer ran 3 times, each time jumping to near head
    // Run 1: synced blocks 1-100
    // Run 2: chain at 300, jumped to 290-300
    // Run 3: chain at 500, jumped to 490-500

    // Insert blocks for run 1: 1-100
    for num in 1i64..=100 {
        conn.execute(
            r#"INSERT INTO blocks (num, hash, parent_hash, timestamp, timestamp_ms, gas_limit, gas_used, miner)
               VALUES ($1, $2, $3, NOW(), $4, 1000000, 100000, $5)"#,
            &[
                &num,
                &vec![num as u8; 32],
                &vec![(num.saturating_sub(1)) as u8; 32],
                &(num * 1000),
                &vec![0u8; 20],
            ],
        )
        .await
        .expect("Failed to insert block");
    }

    // Insert blocks for run 2: 290-300
    for num in 290i64..=300 {
        conn.execute(
            r#"INSERT INTO blocks (num, hash, parent_hash, timestamp, timestamp_ms, gas_limit, gas_used, miner)
               VALUES ($1, $2, $3, NOW(), $4, 1000000, 100000, $5)"#,
            &[
                &num,
                &vec![num as u8; 32],
                &vec![(num - 1) as u8; 32],
                &(num * 1000),
                &vec![0u8; 20],
            ],
        )
        .await
        .expect("Failed to insert block");
    }

    // Insert blocks for run 3: 490-500
    for num in 490i64..=500 {
        conn.execute(
            r#"INSERT INTO blocks (num, hash, parent_hash, timestamp, timestamp_ms, gas_limit, gas_used, miner)
               VALUES ($1, $2, $3, NOW(), $4, 1000000, 100000, $5)"#,
            &[
                &num,
                &vec![num as u8; 32],
                &vec![(num - 1) as u8; 32],
                &(num * 1000),
                &vec![0u8; 20],
            ],
        )
        .await
        .expect("Failed to insert block");
    }

    // Detect all gaps
    let gaps = detect_gaps(&db.pool, u64::MAX)
        .await
        .expect("Failed to detect gaps");

    // Should have 2 gaps:
    // Gap 1: 101-289 (between run 1 and run 2)
    // Gap 2: 301-489 (between run 2 and run 3)
    assert_eq!(
        gaps.len(),
        2,
        "Should detect two gaps from multiple restarts"
    );
    assert_eq!(gaps[0], (101, 289), "First gap should be 101-289");
    assert_eq!(gaps[1], (301, 489), "Second gap should be 301-489");

    // Calculate total gap blocks
    let total_gap_blocks: u64 = gaps.iter().map(|(s, e)| e - s + 1).sum();
    assert_eq!(
        total_gap_blocks,
        189 + 189,
        "Total gap should be 378 blocks"
    );
}

#[tokio::test]
#[serial(db)]
async fn test_gap_detection_single_block_gaps() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    let conn = db.pool.get().await.expect("Failed to get connection");

    // Insert blocks with single-block gaps: 1, 3, 5, 7, 9 (missing 2, 4, 6, 8)
    for num in [1i64, 3, 5, 7, 9] {
        conn.execute(
            r#"INSERT INTO blocks (num, hash, parent_hash, timestamp, timestamp_ms, gas_limit, gas_used, miner)
               VALUES ($1, $2, $3, NOW(), $4, 1000000, 100000, $5)"#,
            &[
                &num,
                &vec![num as u8; 32],
                &vec![(num - 1) as u8; 32],
                &(num * 1000),
                &vec![0u8; 20],
            ],
        )
        .await
        .expect("Failed to insert block");
    }

    let gaps = detect_gaps(&db.pool, u64::MAX)
        .await
        .expect("Failed to detect gaps");

    assert_eq!(gaps.len(), 4, "Should detect four single-block gaps");
    assert_eq!(gaps[0], (2, 2), "Gap at block 2");
    assert_eq!(gaps[1], (4, 4), "Gap at block 4");
    assert_eq!(gaps[2], (6, 6), "Gap at block 6");
    assert_eq!(gaps[3], (8, 8), "Gap at block 8");
}

#[tokio::test]
#[serial(db)]
async fn test_gap_detection_contiguous_blocks() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    let conn = db.pool.get().await.expect("Failed to get connection");

    // Insert contiguous blocks 1-10
    for num in 1i64..=10 {
        conn.execute(
            r#"INSERT INTO blocks (num, hash, parent_hash, timestamp, timestamp_ms, gas_limit, gas_used, miner)
               VALUES ($1, $2, $3, NOW(), $4, 1000000, 100000, $5)"#,
            &[
                &num,
                &vec![num as u8; 32],
                &vec![(num.saturating_sub(1)) as u8; 32],
                &(num * 1000),
                &vec![0u8; 20],
            ],
        )
        .await
        .expect("Failed to insert block");
    }

    let gaps = detect_gaps(&db.pool, u64::MAX)
        .await
        .expect("Failed to detect gaps");

    assert!(gaps.is_empty(), "Contiguous blocks should have no gaps");
}

#[tokio::test]
#[serial(db)]
async fn test_gap_detection_trailing_range() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    // Insert contiguous blocks 1-5, tip is at 9 (missing 6-9 above the highest block)
    insert_blocks(&db, &[1, 2, 3, 4, 5]).await;

    let gaps = detect_all_gaps(&db.pool, 1, 9).await.unwrap();
    assert_eq!(gaps, vec![(6, 9)], "Trailing range should be blocks 6-9");

    // Tip at the highest stored block: nothing is missing.
    let gaps = detect_all_gaps(&db.pool, 1, 5)
        .await
        .expect("Failed to detect gaps");
    assert!(gaps.is_empty(), "No trailing range when the tip is stored");
}

async fn insert_blocks(db: &TestDb, nums: &[i64]) {
    let conn = db.pool.get().await.expect("Failed to get connection");

    for num in nums {
        conn.execute(
            r#"INSERT INTO blocks (num, hash, parent_hash, timestamp, timestamp_ms, gas_limit, gas_used, miner)
               VALUES ($1, $2, $3, NOW(), $4, 1000000, 100000, $5)"#,
            &[
                num,
                &vec![*num as u8; 32],
                &vec![(num - 1) as u8; 32],
                &(num * 1000),
                &vec![0u8; 20],
            ],
        )
        .await
        .expect("Failed to insert block");
    }
}

#[tokio::test]
#[serial(db)]
async fn test_gap_detection_trailing_range_with_other_gaps() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    // Insert blocks 2, 3, 5, tip is at 9 (missing 1, 4 and 6-9)
    insert_blocks(&db, &[2, 3, 5]).await;

    // Leading, internal and trailing gaps, most recent first
    let gaps = detect_all_gaps(&db.pool, 1, 9)
        .await
        .expect("Failed to detect gaps");
    assert_eq!(gaps, vec![(6, 9), (4, 4), (1, 1)]);
}

#[tokio::test]
#[serial(db)]
async fn test_gap_detection_trailing_range_empty_table() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    // detect_all_gaps already reports the whole range, it must not show up twice
    let gaps = detect_all_gaps(&db.pool, 1, 9)
        .await
        .expect("Failed to detect gaps");
    assert_eq!(gaps, vec![(1, 9)], "Whole range should be reported once");

    let gaps = detect_all_gaps(&db.pool, 1, 0)
        .await
        .expect("Failed to detect gaps");
    assert!(gaps.is_empty(), "No gaps when tip_num is 0");
}

#[tokio::test]
#[serial(db)]
async fn test_gap_detection_trailing_range_respects_floor() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    insert_blocks(&db, &[1, 2, 3, 4, 5]).await;

    // Floor inside the trailing range: blocks 6-7 are below it
    let gaps = detect_all_gaps(&db.pool, 8, 9)
        .await
        .expect("Failed to detect gaps");
    assert_eq!(
        gaps,
        vec![(8, 9)],
        "Trailing range should start at the floor"
    );

    // Floor above the tip: nothing is expected in PG
    let gaps = detect_all_gaps(&db.pool, 10, 9)
        .await
        .expect("Failed to detect gaps");
    assert!(gaps.is_empty(), "No trailing range below the floor");
}

#[tokio::test]
#[serial(db)]
async fn test_gap_detection_trailing_range_ignores_blocks_above_tip() {
    let db = TestDb::empty().await;
    db.truncate_all().await;

    // Insert blocks 1-5 and 20, tip is at 9 (missing 6-9 at or below the tip)
    insert_blocks(&db, &[1, 2, 3, 4, 5, 20]).await;

    let gaps = detect_all_gaps(&db.pool, 1, 9)
        .await
        .expect("Failed to detect gaps");
    assert_eq!(gaps, vec![(6, 9)], "Block 20 should not hide blocks 6-9");

    // With the tip at block 20 the same blocks are an ordinary gap, reported once
    let gaps = detect_all_gaps(&db.pool, 1, 20)
        .await
        .expect("Failed to detect gaps");
    assert_eq!(gaps, vec![(6, 19)]);
}

// ============================================================================
// Receipt indexing tests
// ============================================================================

#[tokio::test]
#[serial(db)]
async fn test_sync_receipts() {
    let tempo = TempoNode::from_env();
    tempo.wait_for_ready().await.expect("Tempo node not ready");

    let db = TestDb::empty().await;
    db.truncate_all().await;

    tempo
        .wait_for_block(50)
        .await
        .expect("Block 50 not reached");

    let sinks = SinkSet::new(db.pool.clone());
    let engine = SyncEngine::new(
        ThrottledPool::from_pool(db.pool.clone()),
        sinks,
        &tempo.rpc_url,
    )
    .await
    .expect("Failed to create sync engine");

    // Sync blocks 1-50
    for block_num in 1..=50 {
        engine
            .sync_block(block_num)
            .await
            .unwrap_or_else(|_| panic!("Failed to sync block {block_num}"));
    }

    let conn = db.pool.get().await.expect("Failed to get connection");

    // Verify receipts were synced
    let receipt_count: i64 = conn
        .query_one("SELECT COUNT(*) FROM receipts", &[])
        .await
        .expect("Failed to count receipts")
        .get(0);

    let tx_count: i64 = conn
        .query_one("SELECT COUNT(*) FROM txs", &[])
        .await
        .expect("Failed to count txs")
        .get(0);

    println!("Synced {receipt_count} receipts from blocks 1-50 (txs: {tx_count})");

    // Each transaction should have exactly one receipt
    assert_eq!(
        receipt_count, tx_count,
        "Receipt count should match tx count"
    );

    // If we have receipts, verify structure is correct
    if receipt_count > 0 {
        let receipt = conn
            .query_opt(
                r#"SELECT block_num, tx_idx, tx_hash, "from", gas_used, status 
                   FROM receipts WHERE block_num BETWEEN 1 AND 50 LIMIT 1"#,
                &[],
            )
            .await
            .expect("Failed to query receipt");

        if let Some(r) = receipt {
            let tx_hash: Vec<u8> = r.get(2);
            let from_addr: Vec<u8> = r.get(3);
            let gas_used: i64 = r.get(4);

            assert_eq!(tx_hash.len(), 32, "Tx hash should be 32 bytes");
            assert_eq!(from_addr.len(), 20, "From address should be 20 bytes");
            assert!(gas_used >= 0, "Gas used should be non-negative");
        }
    }
}

#[tokio::test]
#[serial(db)]
async fn test_receipt_tx_hash_matches() {
    let db = TestDb::new().await;

    let conn = db.pool.get().await.expect("Failed to get connection");

    // Verify receipt tx_hash matches corresponding tx hash
    let mismatches: i64 = conn
        .query_one(
            r#"
            SELECT COUNT(*) FROM receipts r
            JOIN txs t ON r.block_num = t.block_num AND r.tx_idx = t.idx
            WHERE r.tx_hash != t.hash
            "#,
            &[],
        )
        .await
        .expect("Failed to check hash matches")
        .get(0);

    assert_eq!(
        mismatches, 0,
        "All receipt tx_hashes should match tx hashes"
    );
}

#[tokio::test]
#[serial(db)]
async fn test_seeded_receipt_stats() {
    let db = TestDb::new().await;

    let receipts = db.receipt_count().await;
    let txs = db.tx_count().await;

    println!("=== Receipt Stats ===");
    println!("Receipts: {receipts}");
    println!("Transactions: {txs}");

    assert_eq!(receipts, txs, "Should have one receipt per transaction");

    let conn = db.pool.get().await.expect("Failed to get connection");

    // Check fee_payer distribution (sponsored txs have fee_payer != from)
    let sponsored: i64 = conn
        .query_one(
            r#"SELECT COUNT(*) FROM receipts WHERE fee_payer IS NOT NULL AND fee_payer != "from""#,
            &[],
        )
        .await
        .expect("Failed to count sponsored txs")
        .get(0);

    println!("Sponsored txs (fee_payer != from): {sponsored}");

    // Check status distribution
    let success: i64 = conn
        .query_one("SELECT COUNT(*) FROM receipts WHERE status = 1", &[])
        .await
        .expect("Failed to count success")
        .get(0);

    let failed: i64 = conn
        .query_one("SELECT COUNT(*) FROM receipts WHERE status = 0", &[])
        .await
        .expect("Failed to count failed")
        .get(0);

    println!("Success: {success}, Failed: {failed}");
}

// ============================================================================
// Query service integration tests - routes through service layer
// ============================================================================

use tidx::service::{PostgresQuery, QueryOptions, execute_query_postgres};
use tokio_postgres::types::Type;

fn default_options() -> QueryOptions {
    QueryOptions {
        timeout_ms: 5000,
        limit: 1000,
    }
}

#[tokio::test]
#[serial(db)]
async fn postgres_pool_reuses_clean_sessions_and_replaces_interrupted_prepares() {
    let db = TestDb::empty().await;
    let pool = tidx::db::connect_pool(&std::env::var("DATABASE_URL").unwrap(), 1)
        .await
        .unwrap();
    async fn backend_pid(pool: &tidx::db::Pool) -> i32 {
        pool.get()
            .await
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0)
    }
    let pid = backend_pid(&pool).await;
    // Local validation must finish even while the only connection is in use.
    let checkout = pool.get().await.unwrap();
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        execute_query_postgres(&pool, "SELECT 'a\0b'", &[], &default_options()),
    )
    .await
    .expect("query rejected before checkout")
    .unwrap_err();
    assert!(error.to_string().contains("NUL byte"), "{error}");
    drop(checkout);
    assert_eq!(backend_pid(&pool).await, pid);
    execute_query_postgres(&pool, "SELECT 1", &[], &default_options())
        .await
        .unwrap();
    assert_eq!(backend_pid(&pool).await, pid);
    assert!(
        execute_query_postgres(
            &pool,
            "SELECT missing_column FROM blocks",
            &[],
            &QueryOptions {
                timeout_ms: 100,
                ..default_options()
            }
        )
        .await
        .is_err()
    );
    // The error was delivered while the reuse check still owns the slot.
    // Its budget extends past the original request deadline.
    assert_eq!(pool.status().available, 0);
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    tokio::time::resume();
    assert_eq!(backend_pid(&pool).await, pid);

    for expire_drain in [false, true] {
        let pid = backend_pid(&pool).await;
        // Cancel an ordinary read while its preparation is waiting for a schema lock.
        let mut admin = db.pool.get().await.unwrap();
        let tx = admin.transaction().await.unwrap();
        tx.batch_execute("LOCK TABLE blocks IN ACCESS EXCLUSIVE MODE")
            .await
            .unwrap();
        let reader = pool.clone();
        let read = tokio::spawn(async move {
            execute_query_postgres(&reader, "SELECT num FROM blocks", &[], &default_options()).await
        });
        let observer = db.pool.get().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let waiting: bool = observer
                    .query_one(
                        "SELECT EXISTS(SELECT FROM pg_locks WHERE pid = $1 AND NOT granted)",
                        &[&pid],
                    )
                    .await
                    .unwrap()
                    .get(0);
                if waiting {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("reader waiting for the schema lock");
        read.abort();
        assert!(read.await.unwrap_err().is_cancelled());
        let status = pool.status();
        assert_eq!(status.size, 1, "a draining connection still owns its slot");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), pool.get())
                .await
                .is_err(),
            "a replacement checkout must wait while the prior prepare is blocked"
        );
        if expire_drain {
            // Advance only the client's clock. PostgreSQL's lock remains held
            // and its real statement timeout has not elapsed.
            tokio::time::pause();
            tokio::time::advance(std::time::Duration::from_secs(70)).await;
            tokio::time::resume();
            let replacement =
                tokio::time::timeout(std::time::Duration::from_secs(2), backend_pid(&pool))
                    .await
                    .expect("the drain deadline must release the checkout");
            assert_ne!(replacement, pid);
        }
        tx.rollback().await.unwrap();
        assert_ne!(backend_pid(&pool).await, pid);
        execute_query_postgres(&pool, "SELECT 1", &[], &default_options())
            .await
            .unwrap();
    }
}

/// Logs whose data is too short or malformed for the queried signature decode
/// to NULL instead of failing every query that reads them.
#[tokio::test]
#[serial(db)]
async fn test_query_malformed_abi_data_decodes_to_null() {
    let db = TestDb::empty().await;
    let block_num = 75_000_004_i64;
    let conn = db.pool.get().await.unwrap();
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
    let word = |n: u8| {
        let mut w = vec![0_u8; 32];
        w[31] = n;
        w
    };
    let string_data = |payload: &[u8]| {
        let mut data = word(32);
        data.extend(word(payload.len() as u8));
        let mut tail = payload.to_vec();
        tail.resize(32, 0);
        data.extend(tail);
        data
    };
    let signature = "Named(string name, bool flag, int256 delta)";
    let topic0 = EventSignature::parse(signature).unwrap().topic0.to_vec();
    let well_formed = {
        let mut data = word(96);
        data.extend(word(1));
        data.extend(vec![0xff; 32]);
        data.extend(word(3));
        let mut tail = b"abc".to_vec();
        tail.resize(32, 0);
        data.extend(tail);
        data
    };
    let malformed: Vec<Vec<u8>> = vec![
        Vec::new(),
        vec![0xff],
        string_data(&[0xff]),
        string_data(&[b'a', 0, b'b']),
        // offset word past the end of the data
        vec![0xff; 32],
        // length word past the end of the data
        [word(32), vec![0xff; 32]].concat(),
    ];
    let logs: Vec<_> = std::iter::once(well_formed)
        .chain(malformed)
        .enumerate()
        .map(|(i, data)| tidx::types::LogRow {
            block_num,
            block_timestamp: chrono::Utc::now(),
            log_idx: i as i32,
            tx_hash: vec![0x78; 32],
            address: vec![0x78; 20],
            selector: Some(topic0.clone()),
            topic0: Some(topic0.clone()),
            data,
            ..Default::default()
        })
        .collect();
    tidx::sync::writer::write_logs(&db.pool, &logs)
        .await
        .unwrap();

    let result = execute_query_postgres(
        &db.pool,
        "SELECT log_idx, name, flag, delta FROM Named WHERE block_num = 75000004 ORDER BY log_idx",
        &[signature],
        &default_options(),
    )
    .await
    .expect("malformed logs must not fail the query");
    let rows = serde_json::json!(result.rows);
    assert_eq!(rows[0], serde_json::json!([0, "abc", true, "-1"]));
    assert_eq!(rows.as_array().unwrap().len(), 7);
    for row in &rows.as_array().unwrap()[1..] {
        assert!(row[1].is_null(), "{row}");
    }
    // Empty data: every column is missing.
    assert_eq!(rows[1], serde_json::json!([1, null, null, null]));
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
}

#[tokio::test]
#[serial(db)]
async fn test_query_blocks_postgres() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        "SELECT num, hash FROM blocks ORDER BY num DESC LIMIT 5",
        &[],
        &opts,
    )
    .await
    .expect("Query failed");

    assert_eq!(result.engine.as_deref(), Some("postgres"));
    assert!(result.row_count > 0, "Expected blocks in seeded data");
    assert!(result.columns.contains(&"num".to_string()));
    assert!(result.columns.contains(&"hash".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_txs_point_lookup() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        "SELECT block_num, hash, \"from\" FROM txs WHERE block_num = 1 LIMIT 10",
        &[],
        &opts,
    )
    .await
    .expect("Query failed");

    assert_eq!(result.engine.as_deref(), Some("postgres"));
}

#[tokio::test]
#[serial(db)]
async fn test_query_logs_with_event_signature() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        "SELECT * FROM transfer LIMIT 10",
        &["Transfer(address indexed from, address indexed to, uint256 value)"],
        &opts,
    )
    .await
    .expect("Query with signature CTE failed");

    assert_eq!(result.engine.as_deref(), Some("postgres"));
    // CTE should decode indexed params
    assert!(result.columns.contains(&"from".to_string()));
    assert!(result.columns.contains(&"to".to_string()));
    assert!(result.columns.contains(&"value".to_string()));
}

/// A static fixed array takes N inline words in the data section, so later
/// params are read from after the whole array.
#[tokio::test]
#[serial(db)]
async fn test_query_static_fixed_array_offsets_later_params() {
    let db = TestDb::empty().await;
    let signature = "Batch(uint256[2] items, uint256 amount, address who)";
    let topic0 = EventSignature::parse(signature).unwrap().topic0.to_vec();
    let block_num = 75_000_002_i64;
    let mut data = vec![0_u8; 128];
    data[31] = 1;
    data[63] = 2;
    data[95] = 3;
    data[108..128].copy_from_slice(&[0x42; 20]);
    let log = tidx::types::LogRow {
        block_num,
        block_timestamp: chrono::Utc::now(),
        tx_hash: vec![0x76; 32],
        address: vec![0x76; 20],
        selector: Some(topic0.clone()),
        topic0: Some(topic0),
        data,
        ..Default::default()
    };
    let conn = db.pool.get().await.unwrap();
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
    tidx::sync::writer::write_logs(&db.pool, std::slice::from_ref(&log))
        .await
        .unwrap();

    let result = execute_query_postgres(
        &db.pool,
        "SELECT amount, who FROM Batch WHERE block_num = 75000002",
        &[signature],
        &default_options(),
    )
    .await
    .expect("fixed array query");
    assert_eq!(
        serde_json::json!(result.rows),
        serde_json::json!([["3", format!("0x{}", "42".repeat(20))]])
    );
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
}

#[tokio::test]
#[serial(db)]
async fn test_query_event_signature_with_user_cte() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        r#"WITH filtered AS (
            SELECT "from", "to", "value", block_num
            FROM transfer
            WHERE "value" IS NOT NULL
        )
        SELECT "from", "to", "value" FROM filtered LIMIT 10"#,
        &["Transfer(address indexed from, address indexed to, uint256 value)"],
        &opts,
    )
    .await
    .expect("Query with signature CTE and user CTE failed");

    assert_eq!(result.engine.as_deref(), Some("postgres"));
    assert!(result.columns.contains(&"from".to_string()));
    assert!(result.columns.contains(&"to".to_string()));
    assert!(result.columns.contains(&"value".to_string()));
}

/// Pushed-down string literals keep their doubled quotes, so the event CTE
/// keeps its selector restriction and the query stays parseable.
#[tokio::test]
#[serial(db)]
async fn test_query_event_pushdown_keeps_escaped_quotes() {
    let db = TestDb::empty().await;
    let block_num = 75_000_003_i64;
    // A log of another event at the same block.
    let other = EventSignature::parse("Other()").unwrap().topic0.to_vec();
    let log = tidx::types::LogRow {
        block_num,
        block_timestamp: chrono::Utc::now(),
        tx_hash: vec![0x77; 32],
        address: vec![0x77; 20],
        selector: Some(other.clone()),
        topic0: Some(other),
        ..Default::default()
    };
    let conn = db.pool.get().await.unwrap();
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
    tidx::sync::writer::write_logs(&db.pool, std::slice::from_ref(&log))
        .await
        .unwrap();

    for sql in [
        "SELECT block_num FROM Memo WHERE block_num = 75000003 AND address > ''' OR address > '''",
        "SELECT block_num FROM Memo WHERE block_num = 75000003 AND address = 'a''b'",
        "SELECT block_num FROM Memo WHERE block_num = 75000003 AND address IN ('a''b', 'c')",
    ] {
        let result = execute_query_postgres(&db.pool, sql, &["Memo()"], &default_options())
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(result.rows.is_empty(), "{sql}: {:?}", result.rows);
    }
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
}

#[tokio::test]
#[serial(db)]
async fn test_query_receipts() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        "SELECT block_num, tx_idx, status, gas_used FROM receipts LIMIT 10",
        &[],
        &opts,
    )
    .await
    .expect("Query failed");

    assert!(result.columns.contains(&"status".to_string()));
    assert!(result.columns.contains(&"gas_used".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_postgres_cell_json_formats() {
    let db = TestDb::empty().await;
    let opts = default_options();

    // NUMERIC is exact decimal text at any width (2^96 + 1, uint256 max,
    // int256 min); non-finite floats and numerics are NULL.
    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT 7::int2 AS i2, -42::int4 AS i4, 9007199254740993::int8 AS i8,
            123.4500::numeric AS num, -0.5::numeric AS neg_num,
            0::numeric AS zero, 0.0010::numeric AS small, 10000.0001::numeric AS mid,
            1234567890123456789012345678901234567890::numeric AS big_num,
            (2::numeric ^ 96 + 1)::numeric(1000, 0) AS u96_plus_1,
            115792089237316195423570985008687907853269984665640564039457584007913129639935::numeric AS u256_max,
            -57896044618658097711785492504343953926634992332820282019728792003956564819968.25::numeric AS i256_min_frac,
            'NaN'::numeric AS nan_num,
            1.5::float8 AS f8, 'NaN'::float8 AS nan,
            '\xDEADbeef'::bytea AS bytes, ''::bytea AS empty_bytes,
            'héllo "q"'::text AS txt, 'v'::varchar AS vc, 'n'::name AS nm,
            '2024-01-02 03:04:05.678+05:30'::timestamptz AS ts, true AS flag,
            NULL::int8 AS null_i8, NULL::numeric AS null_num, NULL::float8 AS null_f8,
            NULL::bytea AS null_bytes, NULL::text AS null_txt,
            NULL::timestamptz AS null_ts, NULL::bool AS null_flag"#,
        &[],
        &opts,
    )
    .await
    .expect("Query failed");

    assert_eq!(
        serde_json::to_string(&result.rows).unwrap(),
        r#"[[7,-42,9007199254740993,"123.4500","-0.5","0","0.0010","10000.0001","1234567890123456789012345678901234567890","79228162514264337593543950337","115792089237316195423570985008687907853269984665640564039457584007913129639935","-57896044618658097711785492504343953926634992332820282019728792003956564819968.25",null,1.5,null,"0xdeadbeef","0x","héllo \"q\"","v","n","2024-01-01T21:34:05.678+00:00",true,null,null,null,null,null,null,null]]"#
    );

    // NUMERIC matches PostgreSQL's own text output, across digit-group
    // boundaries, leading and trailing zero groups, scales and signs.
    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT n, n::text FROM (VALUES
            (0::numeric), (0.000::numeric), (1::numeric), (-1::numeric), (9999::numeric),
            (10000::numeric), (100000000::numeric), (123456789012::numeric),
            (0.0001::numeric), (0.00001::numeric), (-0.000000012300::numeric),
            (1.5e-30::numeric), (12345.6789::numeric), (10000.00010000::numeric),
            (1e40::numeric), (1e40::numeric(60, 5)), (-98765432109876543210.012345::numeric),
            (1e131068::numeric), (1e-16000::numeric), (12e-16380::numeric)
        ) AS t(n)"#,
        &[],
        &opts,
    )
    .await
    .expect("Query failed");
    assert_eq!(result.rows.len(), 20);
    for row in &result.rows {
        assert_eq!(row[0], row[1]);
    }

    // Oversized cells and results fail the query. Values are stored directly
    // so the query itself does not need functions that build large values.
    let block_num = 74_000_000_i64;
    let conn = db.pool.get().await.unwrap();
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
    conn.execute("DELETE FROM receipts WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
    conn.execute(
        "INSERT INTO logs (block_num, block_timestamp, log_idx, tx_idx, tx_hash, address, data)
         VALUES ($1, NOW(), 0, 0, $2, $2, $3), ($1, NOW(), 1, 0, $2, $2, $4),
                ($1, NOW(), 2, 0, $2, $2, $5)",
        &[
            &block_num,
            &vec![0_u8; 20],
            &vec![0xab_u8; 1024 * 1024 + 1],
            &vec![b'a'; 1024 * 1024 + 1],
            &vec![b'"'; 1_000_000],
        ],
    )
    .await
    .unwrap();
    // Nine more rows of the same cell, for a result whose rows each pass the
    // row cap while together they exceed the read budget.
    conn.execute(
        "INSERT INTO logs (block_num, block_timestamp, log_idx, tx_idx, tx_hash, address, data)
         SELECT $1, NOW(), idx, 0, $2, $2, $3 FROM generate_series(3, 11) AS idx",
        &[&block_num, &vec![0_u8; 20], &vec![b'"'; 1_000_000]],
    )
    .await
    .unwrap();
    // Text of 1,000,000 newlines: one byte in the row's text form, `\n` in JSON.
    conn.execute(
        "INSERT INTO receipts (block_num, block_timestamp, tx_idx, tx_hash, \"from\",
                               gas_used, cumulative_gas_used, effective_gas_price)
         VALUES ($1, NOW(), 0, $2, $2, 0, 0, repeat(E'\\n', 1000000))",
        &[&block_num, &vec![0_u8; 32]],
    )
    .await
    .unwrap();
    let columns = |count: usize, expr: &str| {
        (0..count)
            .map(|i| format!("{expr} AS c{i}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    // Ten rows of five cells of 1,000,000 bytes that format as null: each cell
    // passes the cell cap and each row the row cap, together they exceed the
    // 40 MiB read budget.
    let wide_arrays = format!(
        "SELECT {} FROM logs WHERE block_num = 74000000 AND log_idx >= 2",
        columns(5, "ARRAY[data]")
    );
    // Six cells of 1,000,000 newlines: 6 MB on the wire and in the row's text
    // form, 12 MB of escaped JSON.
    let escaped = format!(
        "SELECT {} FROM receipts WHERE block_num = 74000000",
        columns(6, "effective_gas_price")
    );
    for (sql, expected) in [
        (
            "SELECT data FROM logs WHERE block_num = 74000000 AND log_idx = 0",
            "Query result cell exceeded 1048576 bytes",
        ),
        (
            "SELECT encode(data, 'escape') FROM logs WHERE block_num = 74000000 AND log_idx = 1",
            "Query result cell exceeded 1048576 bytes",
        ),
        // Arrays format as null, so only the wire length bounds them.
        (
            "SELECT array_agg(data) FROM logs WHERE block_num = 74000000 AND log_idx = 0",
            "Query result cell exceeded 1048576 bytes",
        ),
        (
            wide_arrays.as_str(),
            "Query read more than 41943040 bytes from the database",
        ),
        (escaped.as_str(), "Query result exceeded 10485760 bytes"),
    ] {
        // Not `expect_err`: its message would print the whole result.
        let Err(err) = execute_query_postgres(&db.pool, sql, &[], &opts).await else {
            panic!("query should fail: {sql}");
        };
        assert!(err.to_string().contains(expected), "{sql}: {err}");
    }
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
    conn.execute("DELETE FROM receipts WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
}

#[tokio::test]
#[serial(db)]
async fn test_query_rejects_oversized_row_server_side() {
    let db = TestDb::empty().await;
    let opts = default_options();

    // Six logs of 1,000,000 bytes: each cell passes the 1 MiB cell cap, but
    // aggregating them builds one value PostgreSQL could grow to 1 GB.
    let block_num = 74_000_001_i64;
    let conn = db.pool.get().await.unwrap();
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
    conn.execute(
        "INSERT INTO logs (block_num, block_timestamp, log_idx, tx_idx, tx_hash, address, data)
         SELECT $1, NOW(), idx, 0, $2, $2, $3 FROM generate_series(0, 5) AS idx",
        &[&block_num, &vec![0_u8; 20], &vec![0xab_u8; 1_000_000]],
    )
    .await
    .unwrap();
    let columns = |count: usize| {
        (0..count)
            .map(|i| format!("left(encode(data, 'hex'), 1000000) AS c{i}"))
            .collect::<Vec<_>>()
            .join(", ")
    };

    // One value of 12,000,000 characters, and eleven cells of 1,000,000
    // characters. Both rows exceed 10 MiB, and PostgreSQL refuses to send them:
    // without that the driver buffers the row, then fails on the 1 MiB cell cap
    // or the 10 MiB response cap.
    let aggregated =
        "SELECT string_agg(encode(data, 'hex'), '') FROM logs WHERE block_num = 74000001";
    let wide = format!(
        "SELECT {} FROM logs WHERE block_num = 74000001 AND log_idx = 0",
        columns(11)
    );
    for sql in [aggregated, wide.as_str()] {
        // Not `expect_err`: its message would print the whole result.
        let Err(err) = execute_query_postgres(&db.pool, sql, &[], &opts).await else {
            panic!("query should fail: {sql}");
        };
        assert_eq!(
            err.to_string(),
            "Query error: Query result row exceeded 10485760 bytes",
            "{sql}"
        );
    }

    // Ten such cells make a row of 10,000,000 characters, under the cap.
    let result = execute_query_postgres(
        &db.pool,
        &format!(
            "SELECT {} FROM logs WHERE block_num = 74000001 AND log_idx = 0",
            columns(10)
        ),
        &[],
        &opts,
    )
    .await
    .expect("a row under the cap must be returned");
    assert_eq!(result.row_count, 1);
    assert!(
        result.rows[0]
            .iter()
            .all(|cell| cell.as_str().unwrap().len() == 1_000_000)
    );

    // The wrapper leaves other results as they are: order, limit, set
    // operations, CTEs, duplicate and unnamed columns, a trailing semicolon.
    for (sql, expected) in [
        (
            "SELECT log_idx FROM logs WHERE block_num = 74000001 ORDER BY log_idx DESC LIMIT 3",
            r#"[[5],[4],[3]]"#,
        ),
        (
            "SELECT log_idx FROM logs WHERE block_num = 74000001 ORDER BY log_idx DESC LIMIT 3;",
            r#"[[5],[4],[3]]"#,
        ),
        (
            "WITH l AS (SELECT log_idx FROM logs WHERE block_num = 74000001) \
             SELECT log_idx FROM l ORDER BY log_idx DESC LIMIT 2",
            r#"[[5],[4]]"#,
        ),
        (
            "SELECT 2 AS n UNION ALL SELECT 1 ORDER BY n",
            r#"[[1],[2]]"#,
        ),
        (
            "SELECT a.log_idx, b.log_idx FROM logs a JOIN logs b ON a.log_idx = b.log_idx + 1 \
             WHERE a.block_num = 74000001 AND b.block_num = 74000001 ORDER BY a.log_idx LIMIT 2",
            r#"[[1,0],[2,1]]"#,
        ),
        ("SELECT 1 + 1, 'x', NULL", r#"[[2,"x",null]]"#),
    ] {
        let result = execute_query_postgres(&db.pool, sql, &[], &opts)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(
            serde_json::to_string(&result.rows).unwrap(),
            expected,
            "{sql}"
        );
    }
    let result = execute_query_postgres(&db.pool, "SELECT 2 AS a, 3 AS a", &[], &opts)
        .await
        .unwrap();
    assert_eq!(result.columns, vec!["a", "a"]);

    // Bound parameters reach the wrapped query.
    let query = PostgresQuery::prepare(
        "SELECT log_idx FROM logs WHERE block_num = $1 ORDER BY log_idx DESC LIMIT 2",
        &[],
        &opts,
    )
    .await
    .unwrap();
    let result = query
        .execute(&db.pool, &[(&block_num, Type::INT8)], &opts)
        .await
        .unwrap();
    assert_eq!(serde_json::to_string(&result.rows).unwrap(), "[[5],[4]]");

    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
}

#[tokio::test]
#[serial(db)]
async fn test_query_rejects_non_select() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(&db.pool, "DELETE FROM blocks", &[], &opts).await;

    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("SELECT"));
}

#[tokio::test]
#[serial(db)]
async fn test_query_error_surfaces_pg_message() {
    let db = TestDb::empty().await;
    let opts = default_options();

    let err = execute_query_postgres(&db.pool, "SELECT 1/0", &[], &opts)
        .await
        .expect_err("division by zero should fail");

    // Query errors must surface the underlying PostgreSQL message; tokio-postgres
    // Display flattens DbError to the literal "db error", hiding it.
    let msg = err.to_string();
    assert!(
        msg.contains("division by zero"),
        "expected PostgreSQL error message in query error, got: {msg:?}"
    );
    assert!(
        msg.contains("22012"),
        "expected SQLSTATE code in query error, got: {msg:?}"
    );
}

#[tokio::test]
#[serial(db)]
async fn test_query_error_with_timeout_text_stays_query_error() {
    let db = TestDb::empty().await;
    let opts = default_options();

    let err = execute_query_postgres(&db.pool, "SELECT 'timeout'::int", &[], &opts)
        .await
        .expect_err("cast should fail");

    // Server text echoing "timeout" must stay a query error; the API maps
    // only the exact "Query timeout" marker to a 408.
    let msg = err.to_string();
    assert!(
        msg.starts_with("Query error:") && msg.contains("timeout"),
        "expected query error echoing user text, got: {msg:?}"
    );
}

#[tokio::test]
#[serial(db)]
async fn test_query_statement_timeout_maps_to_query_timeout() {
    let db = TestDb::empty().await;

    // Hold an exclusive lock so the query blocks past its statement_timeout.
    let mut conn = db.pool.get().await.expect("connection");
    let lock_tx = conn.transaction().await.expect("transaction");
    lock_tx
        .execute("LOCK TABLE blocks IN ACCESS EXCLUSIVE MODE", &[])
        .await
        .expect("lock");

    let opts = QueryOptions {
        timeout_ms: 500,
        limit: 1000,
    };
    let err = execute_query_postgres(&db.pool, "SELECT count(*) FROM blocks", &[], &opts)
        .await
        .expect_err("blocked query should time out");

    // SQLSTATE 57014 (query_canceled) reduces to the exact timeout marker.
    assert_eq!(err.to_string(), "Query timeout");
}

#[tokio::test]
#[serial(db)]
async fn test_query_timeout_covers_waiting_for_a_pooled_connection() {
    let db = TestDb::empty().await;
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let pool = tidx::db::connect_pool(&url, 1).await.expect("pool");
    // Hold the pool's only connection so the query has to wait for one.
    let held = pool.get().await.expect("connection");

    let opts = QueryOptions {
        timeout_ms: 200,
        limit: 1000,
    };
    let started = std::time::Instant::now();
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        execute_query_postgres(&pool, "SELECT 1", &[], &opts),
    )
    .await
    .expect("the query must give up within its own timeout")
    .expect_err("no connection was free");
    assert_eq!(err.to_string(), "Query timeout");
    assert!(started.elapsed() < std::time::Duration::from_secs(2));

    // The tiered and postgres-via-clickhouse routes look up tiered state on a
    // pooled connection before the query: that wait is bounded too.
    let started = std::time::Instant::now();
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tidx::service::execute_query_tiered(&pool, None, 1, "SELECT 1", &[], &opts),
    )
    .await
    .expect("the tiered query must give up within its own timeout")
    .expect_err("no connection was free");
    assert_eq!(err.to_string(), "Query timeout");
    assert!(started.elapsed() < std::time::Duration::from_secs(2));

    let started = std::time::Instant::now();
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tidx::service::execute_query_postgres_via_clickhouse(&pool, "SELECT 1", &[], &opts),
    )
    .await
    .expect("the postgres-via-clickhouse query must give up within its own timeout")
    .expect_err("no connection was free");
    assert_eq!(err.to_string(), "Query timeout");
    assert!(started.elapsed() < std::time::Duration::from_secs(2));

    // Once a connection is free the same query runs.
    drop(held);
    let result = execute_query_postgres(&pool, "SELECT 1", &[], &opts)
        .await
        .expect("query with a free connection");
    assert_eq!(result.row_count, 1);
    drop(db);
}

#[tokio::test]
#[serial(db)]
async fn test_query_float4_timestamp_bpchar_cells() {
    let db = TestDb::empty().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        "SELECT 1.5::float4, 1.1::float4, '2024-01-02 03:04:05'::timestamp, 'ab'::char(3)",
        &[],
        &opts,
    )
    .await
    .expect("Query failed");

    assert_eq!(
        serde_json::to_string(&result.rows).unwrap(),
        r#"[[1.5,1.1,"2024-01-02T03:04:05+00:00","ab "]]"#
    );
}

#[tokio::test]
#[serial(db)]
async fn test_query_composite_column_with_large_result() {
    let db = TestDb::empty().await;
    db.truncate_all().await;
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(
            "INSERT INTO blocks (num, hash, parent_hash, timestamp, timestamp_ms,
                                 gas_limit, gas_used, miner)
             SELECT n, decode(repeat('ab', 32), 'hex'), decode(repeat('cd', 32), 'hex'),
                    NOW(), 0, 100, 50, decode(repeat('ef', 20), 'hex')
             FROM generate_series(1, 10000) n",
        )
        .await
        .unwrap();

    // A fresh connection cannot have the blocks composite type cached. The
    // result must exceed the driver's response buffer: resolving the type
    // after execution starts otherwise waits behind the unread result rows.
    let pool = tidx::db::create_pool_with_size(&std::env::var("DATABASE_URL").unwrap(), 1)
        .await
        .unwrap();
    let result = execute_query_postgres(
        &pool,
        "SELECT b.num, b AS block FROM blocks b ORDER BY b.num LIMIT 10000",
        &[],
        &QueryOptions {
            timeout_ms: 5000,
            limit: 10000,
        },
    )
    .await
    .expect("composite type discovery must not stall query execution");

    assert_eq!(result.columns, vec!["num", "block"]);
    assert_eq!(result.row_count, 10000);
    for (index, row) in result.rows.iter().enumerate() {
        // Composite cells retain their existing null representation, while
        // supported columns must still be returned for every row.
        assert_eq!(
            *row,
            vec![serde_json::json!(index + 1), serde_json::Value::Null]
        );
    }
    db.truncate_all().await;
}

#[tokio::test]
#[serial(db)]
async fn test_query_empty_result_keeps_columns() {
    let db = TestDb::empty().await;

    let result = execute_query_postgres(
        &db.pool,
        "SELECT num, hash AS block_hash FROM blocks WHERE num < 0",
        &[],
        &default_options(),
    )
    .await
    .expect("Query failed");

    assert_eq!(result.columns, vec!["num", "block_hash"]);
    assert_eq!(result.rows, Vec::<Vec<serde_json::Value>>::new());
}

#[tokio::test]
#[serial(db)]
async fn test_query_rejects_forbidden_keywords() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        "SELECT * FROM blocks; DROP TABLE blocks;",
        &[],
        &opts,
    )
    .await;

    assert!(result.is_err());
    // Multiple statements are rejected before checking for specific keywords
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("Multiple statements")
    );
}

#[tokio::test]
#[serial(db)]
async fn test_query_rejects_postgres_lexer_mismatches() {
    let db = TestDb::empty().await;
    let opts = default_options();

    // PostgreSQL ends the comment at `\r` and would run the rest unvalidated.
    let err = execute_query_postgres(
        &db.pool,
        "SELECT 1 AS a --\r, current_setting('data_directory') AS leak",
        &[],
        &opts,
    )
    .await
    .unwrap_err();
    assert_eq!(err.to_string(), "SQL comments are not allowed");

    // PostgreSQL has no raw strings: it reads `r` as a column and the quotes
    // as identifiers, so the call runs.
    let err = execute_query_postgres(
        &db.pool,
        "WITH t AS (SELECT num AS r FROM blocks) \
         SELECT r\"\"\" \", current_setting('data_directory') AS leak, 1 AS \" \"\"\" FROM t",
        &[],
        &opts,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().ends_with("is not allowed"), "{err}");

    // `\r\n` line endings outside comments are fine.
    let result =
        execute_query_postgres(&db.pool, "SELECT count(*) AS n\r\nFROM blocks", &[], &opts)
            .await
            .expect("CRLF query failed");
    assert_eq!(result.columns, ["n"]);
    assert_eq!(result.row_count, 1);
}

#[tokio::test]
#[serial(db)]
async fn test_query_explicit_engine_hint() {
    let db = TestDb::new().await;
    let opts = default_options();

    // PostgreSQL is now the only engine for postgres queries
    let result = execute_query_postgres(
        &db.pool,
        "SELECT COUNT(*) FROM blocks GROUP BY miner",
        &[],
        &opts,
    )
    .await
    .expect("Query failed");

    assert_eq!(result.engine.as_deref(), Some("postgres"));
}

// ============================================================================
// Event signature parsing tests
// ============================================================================

#[tokio::test]
#[serial(db)]
async fn test_event_signature_topic0() {
    let sig = EventSignature::parse("Transfer(address,address,uint256)").unwrap();
    assert!(sig.topic0_hex().starts_with("ddf252ad"));

    let sig = EventSignature::parse("Approval(address,address,uint256)").unwrap();
    assert!(sig.topic0_hex().starts_with("8c5be1e5"));
}

// ============================================================================
// Event CTE generation tests (various signatures)
// ============================================================================

#[tokio::test]
#[serial(db)]
async fn test_query_transfer_with_indexed_params() {
    let db = TestDb::new().await;
    let opts = default_options();

    // Test that the CTE generates correct SQL with indexed params
    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT "from", "to", value FROM transfer LIMIT 5"#,
        &["Transfer(address indexed from, address indexed to, uint256 value)"],
        &opts,
    )
    .await
    .expect("Query with indexed params failed");

    assert_eq!(result.engine.as_deref(), Some("postgres"));
    assert!(result.columns.contains(&"from".to_string()));
    assert!(result.columns.contains(&"to".to_string()));
    assert!(result.columns.contains(&"value".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_approval_signature() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT owner, spender, value FROM Approval LIMIT 5"#,
        &["Approval(address indexed owner, address indexed spender, uint256 value)"],
        &opts,
    )
    .await
    .expect("Query with Approval signature failed");

    assert!(result.columns.contains(&"owner".to_string()));
    assert!(result.columns.contains(&"spender".to_string()));
    assert!(result.columns.contains(&"value".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_swap_complex_signature() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT sender, "amount0In", "amount1In", "amount0Out", "amount1Out", "to" FROM Swap LIMIT 5"#,
        &["Swap(address indexed sender, uint256 amount0In, uint256 amount1In, uint256 amount0Out, uint256 amount1Out, address indexed to)"],
        &opts,
    )
    .await
    .expect("Query with Swap signature failed");

    assert!(result.columns.contains(&"sender".to_string()));
    assert!(result.columns.contains(&"amount0In".to_string()));
    assert!(result.columns.contains(&"to".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_with_aggregation() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT "to", COUNT(*) as cnt FROM transfer GROUP BY "to" ORDER BY cnt DESC LIMIT 10"#,
        &["Transfer(address indexed from, address indexed to, uint256 value)"],
        &opts,
    )
    .await
    .expect("Aggregation query failed");

    assert!(result.columns.contains(&"to".to_string()));
    assert!(result.columns.contains(&"cnt".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_case_insensitive_table_name() {
    let db = TestDb::new().await;
    let opts = default_options();

    // Query with lowercase table name, signature has "Transfer" with capital T
    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT * FROM transfer LIMIT 1"#,
        &["Transfer(address indexed from, address indexed to, uint256 value)"],
        &opts,
    )
    .await
    .expect("Case-insensitive table query failed");

    assert!(result.columns.contains(&"from".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_with_hex_filter() {
    let db = TestDb::new().await;
    let opts = default_options();

    // Query with a hex address filter - should be converted to bytea
    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT * FROM blocks WHERE miner = '0x0000000000000000000000000000000000000000' LIMIT 1"#,
        &[],
        &opts,
    )
    .await
    .expect("Hex filter query failed");

    assert_eq!(result.engine.as_deref(), Some("postgres"));
}

#[tokio::test]
#[serial(db)]
async fn test_query_bytes32_indexed_param() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT role, account, sender FROM RoleGranted LIMIT 5"#,
        &["RoleGranted(bytes32 indexed role, address indexed account, address indexed sender)"],
        &opts,
    )
    .await
    .expect("Query with bytes32 indexed param failed");

    assert!(result.columns.contains(&"role".to_string()));
    assert!(result.columns.contains(&"account".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_fixed_bytes_returns_declared_width() {
    let db = TestDb::empty().await;
    let opts = default_options();
    let signature = "Fixed(bytes4 indexed tag, bytes4 value, bytes32 word)";
    let selector = EventSignature::parse(signature).unwrap().topic0.to_vec();

    let pad = |head: [u8; 4]| [head.as_slice(), &[0u8; 28]].concat();
    let log = tidx::types::LogRow {
        block_num: 1,
        block_timestamp: chrono::Utc::now(),
        tx_hash: vec![0xfb; 32],
        address: vec![0x11; 20],
        selector: Some(selector.clone()),
        topic0: Some(selector.clone()),
        topic1: Some(pad([0xca, 0xfe, 0xba, 0xbe])),
        data: [pad([0xde, 0xad, 0xbe, 0xef]), vec![0x11; 32]].concat(),
        ..Default::default()
    };
    let conn = db.pool.get().await.unwrap();
    let cleanup = "DELETE FROM logs WHERE selector = $1";
    conn.execute(cleanup, &[&selector]).await.unwrap();
    tidx::sync::writer::write_logs(&db.pool, std::slice::from_ref(&log))
        .await
        .unwrap();

    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT tag, "value", word FROM Fixed"#,
        &[signature],
        &opts,
    )
    .await;
    let filtered = execute_query_postgres(
        &db.pool,
        r#"SELECT "value" FROM Fixed WHERE "tag" = '0xcafebabe'"#,
        &[signature],
        &opts,
    )
    .await;
    conn.execute(cleanup, &[&selector]).await.unwrap();

    let result = result.expect("Query with fixed bytes params failed");
    assert_eq!(
        result.rows,
        [vec![
            serde_json::json!("0xcafebabe"),
            serde_json::json!("0xdeadbeef"),
            serde_json::json!(format!("0x{}", "11".repeat(32))),
        ]]
    );
    let filtered = filtered.expect("Filter on indexed fixed bytes param failed");
    assert_eq!(filtered.rows, [vec![serde_json::json!("0xdeadbeef")]]);
}

#[tokio::test]
#[serial(db)]
async fn test_query_fixed_bytes_filter_scopes() {
    let db = TestDb::empty().await;
    let signature = "FilterRegression(bytes4 indexed tag, bytes4 value)";
    let selector = EventSignature::parse(signature).unwrap().topic0.to_vec();
    let opts = default_options();
    let pad = |head: [u8; 4]| [head.as_slice(), &[0u8; 28]].concat();
    let timestamp = chrono::Utc::now();
    let logs = [[0xca, 0xfe, 0xba, 0xbe], [0xde, 0xad, 0xbe, 0xef]]
        .into_iter()
        .enumerate()
        .map(|(i, tag)| tidx::types::LogRow {
            block_num: 9_342_001,
            block_timestamp: timestamp,
            log_idx: i as i32,
            tx_hash: vec![0x34; 32],
            address: vec![0x34; 20],
            selector: Some(selector.clone()),
            topic0: Some(selector.clone()),
            topic1: Some(pad(tag)),
            data: pad(tag),
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let conn = db.pool.get().await.unwrap();
    conn.execute("DELETE FROM logs WHERE selector = $1", &[&selector])
        .await
        .unwrap();
    let result = async {
        tidx::sync::writer::write_logs(&db.pool, &logs).await?;
        let mut results = Vec::new();
        for sql in [
            "SELECT tag FROM FilterRegression WHERE tag = '0xcafebabe'",
            "SELECT tag FROM FilterRegression WHERE '0xcafebabe' = tag",
            r#"SELECT tag FROM FilterRegression WHERE "tag" = '0xcafebabe' OR "tag" = '0xdeadbeef' ORDER BY tag"#,
            r#"SELECT * FROM (SELECT "tag" FROM FilterRegression) q WHERE "tag" = '\xcafebabe'"#,
            "WITH q AS (SELECT tag AS renamed FROM FilterRegression) SELECT renamed FROM q WHERE renamed = '\\xcafebabe'",
            r#"WITH q AS (SELECT '0xcafebabe' AS tag) SELECT q.tag FROM q CROSS JOIN FilterRegression WHERE q."tag" = '0xcafebabe'"#,
            r#"SELECT "value" FROM FilterRegression WHERE "value" = '\xcafebabe'"#,
            r#"SELECT count(*) FROM (SELECT DISTINCT tx_hash, log_idx FROM FilterRegression WHERE "tag" = '0xcafebabe' LIMIT 1000) capped"#,
        ] {
            results.push(execute_query_postgres(&db.pool, sql, &[signature], &opts).await?);
        }
        Ok::<_, anyhow::Error>(results)
    }.await;
    conn.execute("DELETE FROM logs WHERE selector = $1", &[&selector])
        .await
        .unwrap();
    let results = result.expect("fixed bytes filter regression query failed");
    for (i, result) in results.iter().enumerate() {
        let expected = match i {
            2 => vec![
                vec![serde_json::json!("0xcafebabe")],
                vec![serde_json::json!("0xdeadbeef")],
            ],
            5 => vec![vec![serde_json::json!("0xcafebabe")]; 2],
            7 => vec![vec![serde_json::json!(1)]],
            _ => vec![vec![serde_json::json!("0xcafebabe")]],
        };
        assert_eq!(result.rows, expected, "query {i}");
    }
}

#[tokio::test]
#[serial(db)]
async fn test_query_bool_param() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT paused FROM Paused LIMIT 5"#,
        &["Paused(bool paused)"],
        &opts,
    )
    .await
    .expect("Query with bool param failed");

    assert!(result.columns.contains(&"paused".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_unnamed_params() {
    let db = TestDb::new().await;
    let opts = default_options();

    // Unnamed params should become arg0, arg1, arg2
    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT arg0, arg1, arg2 FROM Transfer LIMIT 5"#,
        &["Transfer(address indexed, address indexed, uint256)"],
        &opts,
    )
    .await
    .expect("Query with unnamed params failed");

    assert!(result.columns.contains(&"arg0".to_string()));
    assert!(result.columns.contains(&"arg1".to_string()));
    assert!(result.columns.contains(&"arg2".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_int256_param() {
    let db = TestDb::new().await;
    let opts = default_options();

    let result = execute_query_postgres(
        &db.pool,
        r#"SELECT price FROM PriceUpdate LIMIT 5"#,
        &["PriceUpdate(int256 price)"],
        &opts,
    )
    .await
    .expect("Query with int256 param failed");

    assert!(result.columns.contains(&"price".to_string()));
}

// ============================================================================
// Complex query pattern tests
// ============================================================================

#[tokio::test]
#[serial(db)]
async fn test_query_token_holder_pattern() {
    let db = TestDb::new().await;
    let opts = default_options();

    // Token holder balance calculation pattern
    let sql = r#"
        SELECT holder, SUM(delta) as balance
        FROM (
            SELECT "to" as holder, CAST(value AS numeric) as delta FROM Transfer
            UNION ALL
            SELECT "from" as holder, -CAST(value AS numeric) as delta FROM Transfer
        ) t
        GROUP BY holder
        HAVING SUM(delta) > 0
        LIMIT 10
    "#;

    let result = execute_query_postgres(
        &db.pool,
        sql,
        &["Transfer(address indexed from, address indexed to, uint256 value)"],
        &opts,
    )
    .await
    .expect("Token holder pattern query failed");

    assert!(result.columns.contains(&"holder".to_string()));
    assert!(result.columns.contains(&"balance".to_string()));
}

#[tokio::test]
#[serial(db)]
async fn test_query_daily_stats_pattern() {
    let db = TestDb::new().await;
    let opts = default_options();

    let sql = r#"
        SELECT 
            DATE(block_timestamp) as day,
            COUNT(*) as transfer_count,
            COUNT(DISTINCT "from") as unique_senders
        FROM Transfer
        GROUP BY DATE(block_timestamp)
        ORDER BY day DESC
        LIMIT 10
    "#;

    let result = execute_query_postgres(
        &db.pool,
        sql,
        &["Transfer(address indexed from, address indexed to, uint256 value)"],
        &opts,
    )
    .await
    .expect("Daily stats pattern query failed");

    assert!(result.columns.contains(&"day".to_string()));
    assert!(result.columns.contains(&"transfer_count".to_string()));
}

/// Indexed signed integers are sign-extended to a full topic word and must
/// decode as signed, like the same type in the data section.
#[tokio::test]
#[serial(db)]
async fn test_query_indexed_signed_int_decodes_as_signed() {
    let db = TestDb::empty().await;
    let signature = "TickSet(int24 indexed tick, int24 delta)";
    let topic0 = EventSignature::parse(signature).unwrap().topic0.to_vec();
    let block_num = 75_000_001_i64;
    // tick = -5 in topic1, delta = -7 in the data word
    let mut tick = vec![0xff_u8; 32];
    tick[31] = 0xfb;
    let mut delta = vec![0xff_u8; 32];
    delta[31] = 0xf9;
    let log = tidx::types::LogRow {
        block_num,
        block_timestamp: chrono::Utc::now(),
        tx_hash: vec![0x75; 32],
        address: vec![0x75; 20],
        selector: Some(topic0.clone()),
        topic0: Some(topic0),
        topic1: Some(tick),
        data: delta,
        ..Default::default()
    };
    let conn = db.pool.get().await.unwrap();
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
    tidx::sync::writer::write_logs(&db.pool, std::slice::from_ref(&log))
        .await
        .unwrap();

    for sql in [
        "SELECT tick, delta FROM TickSet WHERE block_num = 75000001",
        "SELECT tick, delta FROM TickSet WHERE block_num = 75000001 AND tick < 0",
        "SELECT tick, delta FROM TickSet WHERE block_num = 75000001 AND tick = -5",
    ] {
        let result = execute_query_postgres(&db.pool, sql, &[signature], &default_options())
            .await
            .expect("signed indexed query");
        assert_eq!(
            serde_json::json!(result.rows),
            serde_json::json!([["-5", "-7"]]),
            "{sql}"
        );
    }
    conn.execute("DELETE FROM logs WHERE block_num = $1", &[&block_num])
        .await
        .unwrap();
}

#[tokio::test]
async fn regression_hex_and_bytes() {
    let db = TestDb::empty().await;
    let address = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let sql = format!(
        "SELECT '{address}' AS literal, '{address}'::bytea AS binary_value, '{address}'::text = '{address}' AS identical"
    );
    let result = execute_query_postgres(&db.pool, &sql, &[], &default_options())
        .await
        .unwrap();
    assert_eq!(
        serde_json::json!(result.rows),
        serde_json::json!([[address, address, true]])
    );
}

#[tokio::test]
async fn regression_binary_aliases() {
    let db = TestDb::empty().await;
    let h = "11".repeat(32);
    let address = "11".repeat(20);
    for sql in [
        format!("SELECT 1 WHERE octet_length(COALESCE(NULL::bytea,'0x{h}'))=32"),
        format!("SELECT 1 WHERE octet_length(CASE WHEN true THEN '0x{h}' ELSE NULL::bytea END)=32"),
        format!(
            "SELECT 1 WHERE octet_length(CASE WHEN false THEN NULL::bytea ELSE '0x{h}' END)=32"
        ),
        format!(
            "SELECT 1 FROM (SELECT NULL::bytea AS v, '0x{h}'::text AS t UNION ALL SELECT '0x{h}', '0x{h}') u WHERE octet_length(v)=32 AND octet_length(t)=66"
        ),
        format!("SELECT 1 WHERE octet_length(COALESCE(NULL::text,'0x{h}'))=66"),
        format!("SELECT 1 WHERE '0x{h}' IN (decode('{h}','hex'), NULL)"),
        format!("SELECT 1 WHERE (decode('{h}','hex'),1)=('0x{h}',1)"),
        format!(
            "SELECT 1 FROM (SELECT decode('{h}','hex') AS hash) a JOIN (SELECT 1 AS n) b ON hash='0x{h}' CROSS JOIN (SELECT 'text' AS hash) c"
        ),
        format!(
            "SELECT 1 FROM (SELECT decode('{h}','hex') AS hash) a CROSS JOIN LATERAL (SELECT a.hash AS value) t WHERE t.value='0x{h}'"
        ),
        format!(
            "SELECT 1 FROM (SELECT decode('{h}','hex') AS hash), (SELECT 1 AS n) WHERE hash='0x{h}'"
        ),
        format!(
            "WITH q(owner) AS (SELECT decode('{h}','hex')) SELECT 1 FROM q WHERE owner='0x{h}'"
        ),
        format!("SELECT 1 FROM (SELECT decode('{h}','hex')) t(owner) WHERE owner='0x{h}'"),
        format!(
            "WITH q AS (SELECT decode('{h}','hex') AS hash) SELECT 1 FROM (WITH q AS (SELECT '0x{h}'::text AS hash) SELECT 1 FROM q WHERE hash='0x{h}') s"
        ),
        format!(
            "SELECT 1 FROM (SELECT decode('{h}','hex') AS hash) a JOIN (SELECT decode('{h}','hex') AS hash) b USING(hash) WHERE hash='0x{h}'"
        ),
        format!(
            "WITH q AS (SELECT a.* FROM (SELECT '0x{h}' AS hash) a CROSS JOIN (SELECT decode('{h}','hex') AS hash) b) SELECT 1 FROM q WHERE hash='0x{h}'"
        ),
        format!(
            "SELECT 1 FROM (SELECT decode('{h}','hex') AS hash) a WHERE hash='0x{h}' INTERSECT SELECT 1 FROM (SELECT decode('{h}','hex') AS hash) b WHERE hash='0x{h}'"
        ),
        format!(
            "SELECT 1 FROM (SELECT decode('{h}','hex') AS hash) a WHERE hash='0x{h}' INTERSECT SELECT 1 FROM (SELECT '0x{h}'::text AS hash) a WHERE hash='0x{h}'"
        ),
        format!(
            "SELECT 1 FROM (SELECT decode('{h}','hex') AS hash) t WHERE EXISTS (SELECT 1 WHERE t.hash='0x{h}')"
        ),
        format!(
            "SELECT 1 FROM (SELECT decode('{h}','hex') AS hash) t WHERE EXISTS (SELECT 1 WHERE hash='0x{h}')"
        ),
        format!(
            "SELECT 1 FROM (SELECT decode('{h}','hex') AS hash) t WHERE EXISTS (SELECT 1 FROM (SELECT '0x{h}'::text AS hash) t WHERE t.hash='0x{h}' AND hash='0x{h}')"
        ),
        format!(
            "SELECT 1 FROM ((SELECT decode('{h}','hex') AS hash) t CROSS JOIN (SELECT 1 AS n) b) WHERE t.hash='0x{h}'"
        ),
        format!(
            "SELECT 1 FROM ((SELECT decode('{h}','hex') AS hash) t CROSS JOIN (SELECT 1 AS n) b) j WHERE j.hash='0x{h}'"
        ),
        format!("SELECT 1 WHERE abi_address(decode('{h}','hex'))='0x{address}'"),
        format!("SELECT 1 WHERE substring(decode('{h}','hex') FROM 1 FOR 20)='0x{address}'"),
        format!("SELECT 1 WHERE CASE decode('{h}','hex') WHEN '0x{h}' THEN true ELSE false END"),
        format!("SELECT 1 WHERE position('0x{address}' IN decode('{h}','hex'))=1"),
        format!("SELECT 1 WHERE '0x{h}' = ANY(ARRAY[decode('{h}','hex')]::bytea[])"),
        format!("SELECT 1 WHERE decode('{h}','hex') = ANY(ARRAY['0x{h}']::bytea[])"),
        format!(
            "SELECT 1 WHERE position('0x{h}' IN '0x{h}'::text)=1 AND substring('0x{h}'::text FROM 1)='0x{h}'"
        ),
        format!("SELECT 1 WHERE CASE '0x{h}'::text WHEN '0x{h}' THEN true ELSE false END"),
        format!(
            "WITH q AS (SELECT decode('{h}','hex') AS owner) SELECT * FROM q WHERE (owner)=('0x{h}')"
        ),
        format!(
            "SELECT * FROM (SELECT decode('{h}','hex') AS h) t WHERE t.h IS NOT DISTINCT FROM '0x{h}'"
        ),
        format!("SELECT * FROM (SELECT '0x{h}' AS hash) t WHERE hash='0x{h}'"),
        format!("SELECT 1 WHERE COALESCE(decode('{h}','hex'),NULL)='0x{h}'"),
        format!("SELECT 1 WHERE BYTEA '0x{h}'=decode('{h}','hex')"),
        format!("SELECT 1 WHERE '0x{h}'::pg_catalog.bytea=decode('{h}','hex')"),
    ] {
        let result = execute_query_postgres(&db.pool, &sql, &[], &default_options())
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1, "{sql}");
    }
}
