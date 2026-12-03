CREATE VIEW IF NOT EXISTS token_supply AS
SELECT
    token,
    if(
        sumIf(amount, `from` = '0x0000000000000000000000000000000000000000')
            >= sumIf(amount, `to` = '0x0000000000000000000000000000000000000000'),
        toUInt256(
            sumIf(amount, `from` = '0x0000000000000000000000000000000000000000')
          - sumIf(amount, `to` = '0x0000000000000000000000000000000000000000')
        ),
        toUInt256(0)
    ) AS supply
FROM token_transfers FINAL
GROUP BY token
HAVING supply > 0
