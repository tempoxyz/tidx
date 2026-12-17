---
tidx: patch
---

Sync now rejects a block's receipts when their numeric fields disagree with the block, instead of storing rows under the wrong keys. Each receipt must carry the block's number and its transaction's index, each log must carry the block's hash and number and its transaction's hash and index, and log indices must strictly increase across the block, so a duplicated or reordered log index can no longer silently drop a log.
