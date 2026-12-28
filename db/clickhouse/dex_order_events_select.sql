-- Decodes the order-state stream of the stablecoin DEX: the union of
-- `OrderPlaced(uint128 indexed orderId, address indexed maker,
-- address indexed token, uint128 amount, bool isBid, int16 tick,
-- bool isFlipOrder, int16 flipTick)` and `OrderFlipped(uint128 indexed orderId,
-- address indexed maker, address indexed token, uint128 amount, bool isBid,
-- int16 tick, int16 flipTick)` from the raw `logs` stream, one row per state
-- change of an order.
--
-- `dex_orders` decodes `OrderPlaced` only, which is not the whole story for
-- flip orders. Since T5 a fully filled flip order is flipped in place: it keeps
-- its `orderId`, its side inverts, its `tick` becomes the old `flipTick`, and
-- the DEX emits `OrderFlipped` instead of a new `OrderPlaced`. This repeats on
-- every full fill. The state that priced a fill is therefore the latest row
-- here strictly before the fill's `(block_num, log_idx)`; the fill that
-- triggers a flip precedes its `OrderFlipped` in the same transaction.
--
-- orderId/maker/token are indexed (topics); `token` is the pair's base token on
-- both events. The data words read here sit at the same offsets on both
-- events, each right-aligned in a 32-byte (64-hex) slot after the `0x` prefix:
--   word0 amount hex 3..66    (value in the low 16 bytes, 35..66)
--   word1 isBid  hex 67..130  (bool in the last byte, 129..130)
--   word2 tick   hex 131..194 (int16, sign-extended; last 2 bytes 191..194)
-- The events differ from word3 on (`isFlipOrder, flipTick` on `OrderPlaced`,
-- `flipTick` on `OrderFlipped`), which is not read. The length check still
-- requires each event's full payload: 5 words for `OrderPlaced`, matching
-- `dex_orders`, and 4 for `OrderFlipped`.
SELECT
    block_num,
    block_timestamp,
    tx_idx,
    log_idx,
    tx_hash,
    address,
    reinterpretAsUInt256(reverse(unhex(substring(topic1, 3, 64)))) AS orderId,
    concat('0x', lower(substring(topic2, 27))) AS maker,
    concat('0x', lower(substring(topic3, 27))) AS token,
    reinterpretAsUInt256(reverse(unhex(substring(data, 3, 64)))) AS amount,
    reinterpretAsUInt8(unhex(substring(data, 129, 2))) AS isBid,
    reinterpretAsInt16(reverse(unhex(substring(data, 191, 4)))) AS tick,
    if(
        selector = '0xc200d837816d02c5ee9bf081cba1a32ab1482de7a738b41c0b357186b0b998cd',
        'placed',
        'flipped'
    ) AS eventType
FROM logs
WHERE
    selector IN (
        '0xc200d837816d02c5ee9bf081cba1a32ab1482de7a738b41c0b357186b0b998cd',
        '0x37a42d10bbce3e94e109a6a44e4479f0ee45dd6ecc6ca902168ea58e01ba32fe'
    )
    AND address = '0xdec0000000000000000000000000000000000000'
    AND topic1 IS NOT NULL
    AND topic2 IS NOT NULL
    AND topic3 IS NOT NULL
    AND length(topic1) >= 66
    AND length(topic2) >= 66
    AND length(topic3) >= 66
    AND length(data) >= if(
        selector = '0xc200d837816d02c5ee9bf081cba1a32ab1482de7a738b41c0b357186b0b998cd',
        322,
        258
    )
