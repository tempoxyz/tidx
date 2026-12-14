CREATE VIEW IF NOT EXISTS token_balances AS
-- Split each amount into two 128-bit limbs. Even UInt64-many rows
-- fit in signed 256-bit limb sums. Borrow before testing the net sign;
-- comparing wrapped cumulative credits and debits loses positive balances.
WITH
    bitShiftLeft(toInt256(1), 128) AS radix,
    sum(toInt256(toUInt128(balance_delta)) * leg) AS low_net,
    sum(toInt256(bitShiftRight(balance_delta, 128)) * leg) AS high_net,
    high_net + intDiv(low_net, radix) AS high_total,
    low_net % radix AS remainder_net
SELECT
    token,
    holder,
    if(high_total > 0 OR (high_total = 0 AND remainder_net > 0),
       toUInt256(high_total * radix + remainder_net), toUInt256(0)) AS balance
FROM token_holder_deltas FINAL
GROUP BY token, holder
HAVING balance > 0
