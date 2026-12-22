---
tidx: patch
---

ClickHouse queries can no longer call `arrayReduce`, `arrayReduceInRanges` or `initializeAggregation`, which take an aggregate function name as a string, or the `IgnoreSet` variants of the `IN` functions, such as `inIgnoreSet`. Call aggregate functions directly, and use the `IN` operator.
