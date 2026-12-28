---
tidx: patch
---

`http.trusted_cidrs` and `http.trusted_proxies` now reject entries with bits set past the prefix (such as `100.64.0.1/10`) and IPv4-mapped entries with a prefix below 96 (such as `::ffff:100.64.0.0/10`, which covered far more than the IPv4 range it names). A mapped entry is stored as its IPv4 network, so `::ffff:100.64.0.0/106` is `100.64.0.0/10`. The README now states that the default `trusted_cidrs` is loopback and that a same-host forwarder which adds no `X-Forwarded-For` makes every caller it relays an admin.
