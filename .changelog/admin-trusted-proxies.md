---
tidx: minor
---

View creation and deletion (`POST /views`, `DELETE /views/{name}`) now resolve the client differently when tidx runs behind a reverse proxy. A new `http.trusted_proxies` list names the proxies whose `X-Forwarded-For` is believed; the client it yields must be in `trusted_cidrs`. `X-Real-IP` is no longer read, and a trusted proxy that forwards no resolvable `X-Forwarded-For` is rejected. If you previously listed a proxy in `trusted_cidrs`, move it to `trusted_proxies`. Requests that carry an `Origin` header are also rejected, so a browser, including one reaching the API through DNS rebinding, can no longer mutate views; `tidx views` and curl are unaffected. Both lists are read together once per request and reload together.
