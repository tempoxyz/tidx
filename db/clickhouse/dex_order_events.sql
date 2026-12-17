CREATE TABLE IF NOT EXISTS dex_order_events (
    block_num       Int64,
    block_timestamp DateTime64(3, 'UTC'),
    tx_idx          Int32,
    log_idx         Int32,
    tx_hash         String,
    address         String,
    orderId         UInt256,
    maker           String,
    token           String,
    amount          UInt256,
    isBid           UInt8,
    tick            Int16,
    eventType       String,

    INDEX idx_maker maker TYPE bloom_filter GRANULARITY 1
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(block_timestamp)
ORDER BY (orderId, block_num, log_idx)
SETTINGS default_compression_codec = 'ZSTD(1)'
