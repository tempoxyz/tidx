---
tidx: patch
---

Sync now rejects a block's receipts when their numeric fields disagree with the block, instead of storing rows under the wrong keys. Each receipt must carry the block's number and its transaction's index, each log must carry the block's hash and number and its transaction's hash and index, and log indices must strictly increase across the block and fit the stored 32-bit index, so a duplicated, reordered or oversized log index can no longer silently drop a log during block sync. The receipt repair worker, which re-fetches receipts only for blocks stored without them, does not run these checks yet.
