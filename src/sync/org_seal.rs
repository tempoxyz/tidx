//! Sealing of account addresses with keys that stay in OpenBao Transit.
//!
//! With `[chains.orgs.seal]`, no account address (see [`crate::address_rules`]) is stored in plaintext
//! anywhere tidx writes. Each is replaced, before it is stored, by a one-way token: the first 20
//! bytes of Transit's HMAC-SHA256 of the address under a key, at key version 1 so tokens never
//! change. The address itself is kept sealed (Transit encryption under the same key) beside it,
//! keyed by its token:
//!
//! - the full-zone copy (PostgreSQL `public` and the ClickHouse full-zone tables), and the
//!   ZoneIdentity state tidx keeps (`zone_identity`, `public.zone_identity_events`), hold tokens
//!   under the zone key (`zone_key`, default `<key_prefix>zone`); `public.address_vault` holds each
//!   address sealed under it;
//! - each org's copy (`org_<n>`) holds tokens under that org's own key (`<key_prefix>org-<n>`);
//!   `org_<n>.address_book` holds each address sealed under it, and `org_<n>.readers` the tokens of
//!   the readers ZoneIdentity allows for the org.
//!
//! So:
//!
//! - tokens keep an address's 20-byte shape: tables, indexes and joins are unchanged, and equal
//!   addresses within a copy still match. Orgs are classified by zone token, so membership needs
//!   no plaintext;
//! - the same address has a different token in the full-zone copy and in every org, so copies
//!   don't join;
//! - tidx's sync role can create keys, HMAC and encrypt under every key, and decrypt under the
//!   zone key only: it turns a zone token back into an address to copy a row into an org, which
//!   it then seals under the org's key. No key leaves OpenBao: neither a database dump, a
//!   replica, a backup nor the archive can turn a token back into an address;
//! - tidx serve turns tokens back into addresses only for a request carrying that org's access
//!   token, and only that org's: it trades the token at the issuer's internal key-service
//!   exchange for a one-minute token OpenBao accepts for that org and chain, and logs in with it
//!   (see [`key_service_token`] and [`Transit::login_with`]). Callers' own tokens never carry
//!   OpenBao's audience, so no token a client holds logs in to OpenBao. The same login makes the
//!   token of the request's reader, which must be in `org_<n>.readers`;
//! - opening the full-zone copy takes decrypt on the zone key, which only a break-glass operator
//!   role configured in OpenBao (not in tidx) should hold besides the sync role;
//! - deleting a key in OpenBao makes its tokens irreversible everywhere.

use crate::{
    address_rules::{AddressRules, CallRule, EventRule, default_calls, default_events},
    types::{LogRow, ReceiptRow, TxRow},
};
use anyhow::{Context, Result, anyhow, bail};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::Mutex,
    time::{Duration, Instant},
};

/// The HMAC key version tokens are made with. Rotating the key never changes a token.
pub const TOKEN_KEY_VERSION: u64 = 1;
/// Transit batch size.
const BATCH: usize = 500;
/// Tokens cached in process before the cache is cleared.
const CACHE_MAX: usize = 1_000_000;

/// `[chains.orgs.seal]`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SealConfig {
    /// OpenBao's address.
    pub transit_addr: String,
    /// The Transit mount (default `tidx-org-keys`).
    #[serde(default = "default_mount")]
    pub transit_mount: String,
    /// The prefix of each org's key name, followed by `org-<n>` (default `tidx-<chain name>-`).
    #[serde(default)]
    pub key_prefix: Option<String>,
    /// The key the full-zone copy is sealed under (default `<key_prefix>zone`).
    #[serde(default)]
    pub zone_key: Option<String>,
    /// The auth mount tidx sync logs in on with its service-account token.
    pub writer_auth_mount: String,
    /// The auth role it logs in as (policy: create keys, HMAC and encrypt under every key;
    /// decrypt under the zone key only).
    pub writer_auth_role: String,
    /// The projected service-account token (default `/var/run/secrets/openbao/token`).
    #[serde(default = "default_jwt_path")]
    pub writer_jwt_path: String,
    /// The issuer's internal key-service exchange (`POST`, `Authorization: Bearer <caller token>`),
    /// which answers with a one-minute token for the reader login, for the caller's org and this
    /// chain only.
    pub key_token_url: String,
    /// The JWT auth mount that accepts key-service tokens.
    pub reader_auth_mount: String,
    /// The role it logs them in as (policy: HMAC and decrypt on the token's org key).
    pub reader_auth_role: String,
    /// PEM file of the CA OpenBao's certificate is verified against, beside the system roots.
    #[serde(default)]
    pub ca_file: Option<String>,
    /// Events whose address slots are sealed (default: token transfers, approvals, mints, burns).
    #[serde(default = "default_events")]
    pub events: Vec<EventRule>,
    /// Calls whose address arguments are sealed (default: token transfer, approve, mint calls).
    #[serde(default = "default_calls")]
    pub calls: Vec<CallRule>,
    /// Addresses never sealed, such as system contracts queries filter by.
    #[serde(default)]
    pub keep: Vec<String>,
}

fn default_mount() -> String {
    "tidx-org-keys".into()
}

fn default_jwt_path() -> String {
    "/var/run/secrets/openbao/token".into()
}

impl SealConfig {
    /// The key name prefix for chain `chain_name`.
    pub fn prefix(&self, chain_name: &str) -> String {
        self.key_prefix
            .clone()
            .unwrap_or_else(|| format!("tidx-{chain_name}-"))
    }

    /// The zone key's name for chain `chain_name`.
    pub fn zone_key(&self, chain_name: &str) -> String {
        self.zone_key
            .clone()
            .unwrap_or_else(|| format!("{}zone", self.prefix(chain_name)))
    }

    /// An OpenBao HTTP client honoring `ca_file`.
    pub fn http(&self) -> Result<reqwest::Client> {
        let mut builder = reqwest::Client::builder().timeout(Duration::from_secs(15));
        if let Some(path) = &self.ca_file {
            let pem = std::fs::read(path).with_context(|| format!("seal.ca_file {path}"))?;
            builder = builder.add_root_certificate(reqwest::Certificate::from_pem(&pem)?);
        }
        Ok(builder.build()?)
    }
}

/// How a [`Transit`] client gets its OpenBao token.
enum Auth {
    /// A service-account login, renewed at three quarters of its lease.
    Login {
        mount: String,
        role: String,
        jwt_path: String,
    },
    /// A token already issued (a caller's org login, or tests).
    Token(String),
}

/// A Transit client for one mount.
pub struct Transit {
    http: reqwest::Client,
    addr: String,
    mount: String,
    auth: Auth,
    session: Mutex<Option<(String, Instant)>>,
}

impl fmt::Debug for Transit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transit")
            .field("addr", &self.addr)
            .field("mount", &self.mount)
            .finish_non_exhaustive()
    }
}

impl Transit {
    /// A client that logs in with the service-account token at `jwt_path`.
    pub fn with_login(
        http: reqwest::Client,
        addr: &str,
        mount: &str,
        auth_mount: &str,
        role: &str,
        jwt_path: &str,
    ) -> Self {
        Self::new(
            http,
            addr,
            mount,
            Auth::Login {
                mount: auth_mount.into(),
                role: role.into(),
                jwt_path: jwt_path.into(),
            },
        )
    }

    /// A client with an OpenBao token.
    pub fn with_token(http: reqwest::Client, addr: &str, mount: &str, token: &str) -> Self {
        Self::new(http, addr, mount, Auth::Token(token.into()))
    }

    fn new(http: reqwest::Client, addr: &str, mount: &str, auth: Auth) -> Self {
        Self {
            http,
            addr: addr.trim_end_matches('/').into(),
            mount: mount.into(),
            auth,
            session: Mutex::new(None),
        }
    }

    /// Logs in on `auth_mount` as `role` with `jwt` (a caller's org access token) and returns a
    /// client for that login, valid for the login's lease.
    pub async fn login_with(
        http: reqwest::Client,
        addr: &str,
        mount: &str,
        auth_mount: &str,
        role: &str,
        jwt: &str,
    ) -> Result<(Self, Duration)> {
        let addr = addr.trim_end_matches('/');
        let (token, lease) = login(&http, addr, auth_mount, role, jwt).await?;
        Ok((Self::with_token(http, addr, mount, &token), lease))
    }

    async fn token(&self) -> Result<String> {
        let (mount, role, jwt_path) = match &self.auth {
            Auth::Token(token) => return Ok(token.clone()),
            Auth::Login {
                mount,
                role,
                jwt_path,
            } => (mount, role, jwt_path),
        };
        if let Some((token, until)) = self
            .session
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            && until > Instant::now()
        {
            return Ok(token);
        }
        let jwt = tokio::fs::read_to_string(jwt_path)
            .await
            .with_context(|| format!("read {jwt_path}"))?;
        let (token, lease) = login(&self.http, &self.addr, mount, role, jwt.trim()).await?;
        *self.session.lock().unwrap_or_else(|p| p.into_inner()) =
            Some((token.clone(), Instant::now() + lease * 3 / 4));
        Ok(token)
    }

    async fn post(&self, path: &str, body: Value) -> Result<Value> {
        let token = self.token().await?;
        let response = self
            .http
            .post(format!("{}/v1/{}/{path}", self.addr, self.mount))
            .header("X-Vault-Token", token)
            .json(&body)
            .send()
            .await
            .with_context(|| format!("Transit {path}"))?;
        let status = response.status();
        let body: Value = response.json().await.unwrap_or_default();
        if !status.is_success() {
            let errors = body["errors"].as_array().map(|e| {
                e.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("; ")
            });
            bail!("Transit {path}: {status} {}", errors.unwrap_or_default());
        }
        Ok(body)
    }

    /// Creates `key` (`aes256-gcm96`, not exportable) if it does not exist.
    pub async fn ensure_key(&self, key: &str) -> Result<()> {
        self.post(&format!("keys/{key}"), json!({ "type": "aes256-gcm96" }))
            .await
            .map(drop)
    }

    /// The HMAC-SHA256 of each input under `key` at [`TOKEN_KEY_VERSION`].
    pub async fn hmac(&self, key: &str, inputs: &[&[u8]]) -> Result<Vec<[u8; 32]>> {
        let mut out = Vec::with_capacity(inputs.len());
        for chunk in inputs.chunks(BATCH) {
            let batch: Vec<Value> = chunk
                .iter()
                .map(|i| json!({ "input": STANDARD.encode(i) }))
                .collect();
            let body = self
                .post(
                    &format!("hmac/{key}/sha2-256"),
                    json!({ "batch_input": batch, "key_version": TOKEN_KEY_VERSION }),
                )
                .await?;
            for result in batch_results(&body, chunk.len())? {
                let hmac = result["hmac"]
                    .as_str()
                    .ok_or_else(|| anyhow!("Transit hmac: no hmac"))?;
                let raw = STANDARD.decode(strip_prefix(hmac)?)?;
                out.push(
                    raw.try_into()
                        .map_err(|_| anyhow!("Transit hmac: not 32 bytes"))?,
                );
            }
        }
        Ok(out)
    }

    /// Each input encrypted under `key` (random nonce: equal inputs give different ciphertexts).
    pub async fn encrypt(&self, key: &str, inputs: &[&[u8]]) -> Result<Vec<String>> {
        let mut out = Vec::with_capacity(inputs.len());
        for chunk in inputs.chunks(BATCH) {
            let batch: Vec<Value> = chunk
                .iter()
                .map(|i| json!({ "plaintext": STANDARD.encode(i) }))
                .collect();
            let body = self
                .post(&format!("encrypt/{key}"), json!({ "batch_input": batch }))
                .await?;
            for result in batch_results(&body, chunk.len())? {
                out.push(
                    result["ciphertext"]
                        .as_str()
                        .ok_or_else(|| anyhow!("Transit encrypt: no ciphertext"))?
                        .to_owned(),
                );
            }
        }
        Ok(out)
    }

    /// Each ciphertext decrypted under `key`.
    pub async fn decrypt(&self, key: &str, ciphertexts: &[&str]) -> Result<Vec<Vec<u8>>> {
        let mut out = Vec::with_capacity(ciphertexts.len());
        for chunk in ciphertexts.chunks(BATCH) {
            let batch: Vec<Value> = chunk.iter().map(|c| json!({ "ciphertext": c })).collect();
            let body = self
                .post(&format!("decrypt/{key}"), json!({ "batch_input": batch }))
                .await?;
            for result in batch_results(&body, chunk.len())? {
                let plain = result["plaintext"]
                    .as_str()
                    .ok_or_else(|| anyhow!("Transit decrypt: no plaintext"))?;
                out.push(STANDARD.decode(plain)?);
            }
        }
        Ok(out)
    }
}

/// Trades a caller's org access token for a key-service token at `url`: the only token the
/// reader login accepts.
pub async fn key_service_token(http: &reqwest::Client, url: &str, caller: &str) -> Result<String> {
    let response = http
        .post(url)
        .bearer_auth(caller)
        .send()
        .await
        .context("key-service exchange")?;
    let status = response.status();
    if !status.is_success() {
        bail!("key-service exchange: {status}");
    }
    let body: Value = response.json().await.context("key-service exchange")?;
    body["access_token"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| anyhow!("key-service exchange: no access_token"))
}

async fn login(
    http: &reqwest::Client,
    addr: &str,
    auth_mount: &str,
    role: &str,
    jwt: &str,
) -> Result<(String, Duration)> {
    let response = http
        .post(format!("{addr}/v1/auth/{auth_mount}/login"))
        .json(&json!({ "role": role, "jwt": jwt }))
        .send()
        .await
        .context("OpenBao login")?;
    let status = response.status();
    let body: Value = response.json().await.unwrap_or_default();
    if !status.is_success() {
        bail!("OpenBao login on {auth_mount}: {status}");
    }
    let token = body["auth"]["client_token"]
        .as_str()
        .ok_or_else(|| anyhow!("OpenBao login: no client_token"))?;
    let lease = Duration::from_secs(body["auth"]["lease_duration"].as_u64().unwrap_or(60));
    Ok((token.to_owned(), lease))
}

fn batch_results(body: &Value, expected: usize) -> Result<&Vec<Value>> {
    let results = body["data"]["batch_results"]
        .as_array()
        .ok_or_else(|| anyhow!("Transit: no batch_results"))?;
    if results.len() != expected {
        bail!(
            "Transit answered {} results for {expected} inputs",
            results.len()
        );
    }
    if let Some(error) = results
        .iter()
        .find_map(|r| r["error"].as_str().filter(|e| !e.is_empty()))
    {
        bail!("Transit: {error}");
    }
    Ok(results)
}

/// `vault:v<n>:<base64>` → `<base64>`.
fn strip_prefix(value: &str) -> Result<&str> {
    let mut parts = value.splitn(3, ':');
    match (parts.next(), parts.next(), parts.next()) {
        (Some("vault"), Some(_), Some(rest)) => Ok(rest),
        _ => Err(anyhow!("Transit: unexpected value format")),
    }
}

/// The token of an HMAC: its first 20 bytes.
pub fn token_of(hmac: &[u8; 32]) -> [u8; 20] {
    hmac[..20].try_into().expect("20 of 32 bytes")
}

/// A new address book entry: a token and its sealed address.
pub type BookEntry = ([u8; 20], String);

/// Tokens made by this process: key name -> address -> token, and the zone key's tokens back
/// to their addresses.
#[derive(Default)]
struct Cache {
    tokens: HashMap<String, HashMap<[u8; 20], [u8; 20]>>,
    opened: HashMap<[u8; 20], [u8; 20]>,
    len: usize,
}

impl Cache {
    fn make_room(&mut self, more: usize) {
        if self.len + more > CACHE_MAX {
            *self = Self::default();
        }
    }

    fn insert(&mut self, key: &str, address: [u8; 20], token: [u8; 20], zone: bool) {
        if self
            .tokens
            .entry(key.to_owned())
            .or_default()
            .insert(address, token)
            .is_none()
        {
            self.len += 1;
        }
        if zone {
            self.opened.insert(token, address);
        }
    }
}

/// Seals rows as tidx sync writes them: the full-zone copy under the zone key, and each org's
/// copy under that org's key.
pub struct OrgSealer {
    rules: AddressRules,
    transit: Transit,
    prefix: String,
    zone_key: String,
    cache: Mutex<Cache>,
    keys: Mutex<HashSet<String>>,
}

impl fmt::Debug for OrgSealer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrgSealer")
            .field("prefix", &self.prefix)
            .field("zone_key", &self.zone_key)
            .field("transit", &self.transit)
            .finish_non_exhaustive()
    }
}

impl OrgSealer {
    /// The sealer for chain `chain_name` from `config`, logging in as the writer.
    pub fn new(config: &SealConfig, chain_name: &str) -> Result<Self> {
        let rules = AddressRules::new(&config.events, &config.calls, &config.keep)?;
        let transit = Transit::with_login(
            config.http()?,
            &config.transit_addr,
            &config.transit_mount,
            &config.writer_auth_mount,
            &config.writer_auth_role,
            &config.writer_jwt_path,
        );
        Ok(
            Self::with_transit(rules, transit, config.prefix(chain_name))
                .with_zone_key(config.zone_key(chain_name)),
        )
    }

    /// A sealer over an existing client (tests), with the zone key `<prefix>zone`.
    pub fn with_transit(rules: AddressRules, transit: Transit, prefix: String) -> Self {
        Self {
            rules,
            transit,
            zone_key: format!("{prefix}zone"),
            prefix,
            cache: Mutex::default(),
            keys: Mutex::default(),
        }
    }

    /// Seals the full-zone copy under `key` instead.
    pub fn with_zone_key(mut self, key: String) -> Self {
        self.zone_key = key;
        self
    }

    /// Also seals the address slots of an event (topic indexes 1 to 3 and data words).
    pub fn add_event(&mut self, topic0: [u8; 32], topics: &[usize], data_words: &[usize]) {
        self.rules.add_event(topic0, topics, data_words);
    }

    /// The address slots sealed.
    pub fn rules(&self) -> &AddressRules {
        &self.rules
    }

    /// The org's key name.
    pub fn key(&self, org_id: i64) -> String {
        format!("{}org-{org_id}", self.prefix)
    }

    /// The zone key's name.
    pub fn zone_key(&self) -> &str {
        &self.zone_key
    }

    /// Forgets every token this process made, so that the next seal makes (and returns book
    /// entries for) them again. Call it when writing book entries may have failed.
    pub fn forget(&self) {
        *self.cache.lock().unwrap_or_else(|p| p.into_inner()) = Cache::default();
    }

    /// The token of each address under `key`, and the book entries of tokens this process
    /// had not made before.
    pub async fn tokens(
        &self,
        key: &str,
        addresses: &[[u8; 20]],
    ) -> Result<(HashMap<[u8; 20], [u8; 20]>, Vec<BookEntry>)> {
        let mut map = HashMap::with_capacity(addresses.len());
        let mut missing = Vec::new();
        {
            let cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
            let known = cache.tokens.get(key);
            let mut seen = HashSet::with_capacity(addresses.len());
            for address in addresses {
                if !seen.insert(*address) {
                    continue;
                }
                match known.and_then(|k| k.get(address)) {
                    Some(token) => {
                        map.insert(*address, *token);
                    }
                    None => missing.push(*address),
                }
            }
        }
        let mut entries = Vec::new();
        if missing.is_empty() {
            return Ok((map, entries));
        }
        let fresh_key = self
            .keys
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key.to_owned());
        if fresh_key && let Err(e) = self.transit.ensure_key(key).await {
            self.keys
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(key);
            return Err(e);
        }
        let inputs: Vec<&[u8]> = missing.iter().map(|a| a.as_slice()).collect();
        let hmacs = self.transit.hmac(key, &inputs).await?;
        let sealed = self.transit.encrypt(key, &inputs).await?;
        let zone = key == self.zone_key;
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        cache.make_room(missing.len());
        for ((address, hmac), sealed) in missing.iter().zip(&hmacs).zip(sealed) {
            let token = token_of(hmac);
            cache.insert(key, *address, token, zone);
            map.insert(*address, token);
            entries.push((token, sealed));
        }
        Ok((map, entries))
    }

    /// Replaces every account address in the rows with its token under `key`, and returns the
    /// book entries for tokens this process had not made before.
    pub async fn seal_under(
        &self,
        key: &str,
        txs: &mut [TxRow],
        logs: &mut [LogRow],
        receipts: &mut [ReceiptRow],
    ) -> Result<Vec<BookEntry>> {
        let addresses: Vec<[u8; 20]> = self
            .rules
            .collect(txs, logs, receipts)
            .into_iter()
            .collect();
        if addresses.is_empty() {
            return Ok(Vec::new());
        }
        let (map, entries) = self.tokens(key, &addresses).await?;
        self.rules.rewrite(txs, logs, receipts, &map);
        Ok(entries)
    }

    /// Seals an org's copy under the org's key.
    pub async fn seal(
        &self,
        org_id: i64,
        txs: &mut [TxRow],
        logs: &mut [LogRow],
        receipts: &mut [ReceiptRow],
    ) -> Result<Vec<BookEntry>> {
        self.seal_under(&self.key(org_id), txs, logs, receipts)
            .await
    }

    /// Seals full-zone rows under the zone key. The entries belong in `public.address_vault`.
    pub async fn seal_zone(
        &self,
        txs: &mut [TxRow],
        logs: &mut [LogRow],
        receipts: &mut [ReceiptRow],
    ) -> Result<Vec<BookEntry>> {
        let key = self.zone_key.clone();
        self.seal_under(&key, txs, logs, receipts).await
    }

    /// The addresses of the given zone tokens: from this process's cache, else from
    /// `public.address_vault`, decrypted under the zone key. Values that are not zone tokens are
    /// left out.
    pub async fn open_zone<C: tokio_postgres::GenericClient + Sync>(
        &self,
        client: &C,
        tokens: &[[u8; 20]],
    ) -> Result<HashMap<[u8; 20], [u8; 20]>> {
        let mut map = HashMap::with_capacity(tokens.len());
        let mut missing: Vec<Vec<u8>> = Vec::new();
        {
            let cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
            for token in tokens {
                match cache.opened.get(token) {
                    Some(address) => {
                        map.insert(*token, *address);
                    }
                    None => missing.push(token.to_vec()),
                }
            }
        }
        if missing.is_empty() {
            return Ok(map);
        }
        missing.sort_unstable();
        missing.dedup();
        let rows = client
            .query(
                "SELECT token, sealed FROM public.address_vault WHERE token = ANY($1::bytea[])",
                &[&missing],
            )
            .await
            .context("read public.address_vault")?;
        if rows.is_empty() {
            return Ok(map);
        }
        let found: Vec<(Vec<u8>, String)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
        let sealed: Vec<&str> = found.iter().map(|(_, s)| s.as_str()).collect();
        let opened = self
            .transit
            .decrypt(&self.zone_key, &sealed)
            .await
            .context("open zone tokens")?;
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        cache.make_room(found.len());
        for ((token, _), address) in found.iter().zip(opened) {
            let (Ok(token), Ok(address)) = (
                <[u8; 20]>::try_from(token.as_slice()),
                <[u8; 20]>::try_from(address.as_slice()),
            ) else {
                bail!("address_vault: malformed entry");
            };
            cache.insert(&self.zone_key, address, token, true);
            map.insert(token, address);
        }
        Ok(map)
    }

    /// Turns the zone tokens in the rows back into addresses (see [`Self::open_zone`]).
    pub async fn unseal_zone<C: tokio_postgres::GenericClient + Sync>(
        &self,
        client: &C,
        txs: &mut [TxRow],
        logs: &mut [LogRow],
        receipts: &mut [ReceiptRow],
    ) -> Result<()> {
        let tokens: Vec<[u8; 20]> = self
            .rules
            .collect(txs, logs, receipts)
            .into_iter()
            .collect();
        if tokens.is_empty() {
            return Ok(());
        }
        let map = self.open_zone(client, &tokens).await?;
        self.rules.rewrite(txs, logs, receipts, &map);
        Ok(())
    }
}

/// The address book's DDL in `schema`.
pub fn book_ddl(schema: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {schema}.address_book (token BYTEA PRIMARY KEY, sealed TEXT NOT NULL);"
    )
}

/// The zone's address vault: each zone token and its address sealed under the zone key.
pub const VAULT_DDL: &str = "CREATE TABLE IF NOT EXISTS public.address_vault (token BYTEA PRIMARY KEY, sealed TEXT NOT NULL);";

/// Inserts `entries` into `schema`'s address book, keeping entries already there.
pub async fn write_book<C: tokio_postgres::GenericClient + Sync>(
    client: &C,
    schema: &str,
    entries: &[BookEntry],
) -> Result<()> {
    write_entries(
        client,
        &book_ddl(schema),
        &format!("{schema}.address_book"),
        entries,
    )
    .await
}

/// Inserts `entries` into `public.address_vault`, keeping entries already there.
pub async fn write_vault<C: tokio_postgres::GenericClient + Sync>(
    client: &C,
    entries: &[BookEntry],
) -> Result<()> {
    write_entries(client, VAULT_DDL, "public.address_vault", entries).await
}

async fn write_entries<C: tokio_postgres::GenericClient + Sync>(
    client: &C,
    ddl: &str,
    table: &str,
    entries: &[BookEntry],
) -> Result<()> {
    if entries.is_empty() {
        return Ok(());
    }
    client
        .batch_execute(ddl)
        .await
        .with_context(|| format!("create {table}"))?;
    let tokens: Vec<Vec<u8>> = entries.iter().map(|(t, _)| t.to_vec()).collect();
    let sealed: Vec<&str> = entries.iter().map(|(_, s)| s.as_str()).collect();
    client
        .execute(
            &format!(
                "INSERT INTO {table} (token, sealed) \
                 SELECT * FROM unnest($1::bytea[], $2::text[]) ON CONFLICT (token) DO NOTHING"
            ),
            &[&tokens, &sealed],
        )
        .await
        .with_context(|| format!("write {table}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_keeps_tokens_per_key_and_opens_only_zone_tokens() {
        let mut cache = Cache::default();
        cache.insert("org-1", [1; 20], [2; 20], false);
        cache.insert("zone", [1; 20], [3; 20], true);
        cache.insert("zone", [1; 20], [3; 20], true);
        assert_eq!(cache.len, 2);
        assert_eq!(cache.tokens["org-1"][&[1; 20]], [2; 20]);
        assert_eq!(cache.opened.get(&[3; 20]), Some(&[1; 20]));
        assert_eq!(
            cache.opened.get(&[2; 20]),
            None,
            "org tokens are never opened here"
        );
        cache.make_room(CACHE_MAX);
        assert_eq!(cache.len, 0);
        assert!(cache.opened.is_empty());
    }

    #[test]
    fn strips_transit_prefixes_and_truncates_tokens() {
        assert_eq!(strip_prefix("vault:v1:QUJD").unwrap(), "QUJD");
        assert!(strip_prefix("QUJD").is_err());
        let hmac = [7u8; 32];
        assert_eq!(token_of(&hmac), [7u8; 20]);
    }

    /// The reader trades the caller's token, as a bearer credential, for the key-service token,
    /// and refuses anything but a successful answer that holds one.
    #[tokio::test]
    async fn trades_the_caller_token_at_the_key_service() {
        use axum::{Json, Router, http::HeaderMap, http::StatusCode, routing::post};
        let app = Router::new().route(
            "/v1/token/key-service",
            post(|headers: HeaderMap| async move {
                match headers.get("authorization").and_then(|v| v.to_str().ok()) {
                    Some("Bearer caller") => (
                        StatusCode::OK,
                        Json(json!({ "access_token": "for-openbao", "expires_in": 60 })),
                    ),
                    Some("Bearer empty") => (StatusCode::OK, Json(json!({}))),
                    _ => (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({ "error": "invalid_token" })),
                    ),
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/v1/token/key-service",
            listener.local_addr().unwrap()
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let http = reqwest::Client::new();
        assert_eq!(
            key_service_token(&http, &url, "caller").await.unwrap(),
            "for-openbao"
        );
        assert!(key_service_token(&http, &url, "other").await.is_err());
        assert!(key_service_token(&http, &url, "empty").await.is_err());
    }

    #[test]
    fn parses_config_with_defaults() {
        let config: SealConfig = toml::from_str(
            r#"
            transit_addr = "https://bao:8200"
            writer_auth_mount = "jwt-prd"
            writer_auth_role = "w"
            key_token_url = "https://exchange.internal/v1/token/key-service"
            reader_auth_mount = "jwt-tidx-tenant"
            reader_auth_role = "r"
            "#,
        )
        .unwrap();
        assert_eq!(config.transit_mount, "tidx-org-keys");
        assert_eq!(
            config.prefix("moderato-zone-internal"),
            "tidx-moderato-zone-internal-"
        );
        assert_eq!(config.writer_jwt_path, "/var/run/secrets/openbao/token");
        assert_eq!(
            config.zone_key("moderato-zone-internal"),
            "tidx-moderato-zone-internal-zone"
        );
        assert!(config.events.len() > 1);
    }

    /// Against a dev OpenBao (`TIDX_TEST_BAO_ADDR`, `TIDX_TEST_BAO_TOKEN`) with a Transit mount
    /// at `tidx-org-keys`.
    #[tokio::test]
    async fn seals_with_per_org_tokens_that_only_the_key_reverses() {
        let (Ok(addr), Ok(token)) = (
            std::env::var("TIDX_TEST_BAO_ADDR"),
            std::env::var("TIDX_TEST_BAO_TOKEN"),
        ) else {
            return;
        };
        let transit = Transit::with_token(reqwest::Client::new(), &addr, "tidx-org-keys", &token);
        let prefix = format!("tidx-test-{}-", std::process::id());
        let sealer = OrgSealer::with_transit(AddressRules::with_defaults(), transit, prefix);
        let member = [0x42u8; 20];
        let tx = || {
            vec![TxRow {
                from: member.to_vec(),
                ..TxRow::default()
            }]
        };
        let (mut a, mut b, mut again) = (tx(), tx(), tx());
        let entries_a = sealer.seal(1, &mut a, &mut [], &mut []).await.unwrap();
        let entries_b = sealer.seal(2, &mut b, &mut [], &mut []).await.unwrap();
        assert_ne!(a[0].from, member.to_vec(), "no plaintext address is stored");
        assert_ne!(a[0].from, b[0].from, "orgs' tokens don't join");
        assert_eq!(entries_a.len(), 1);
        assert!(
            sealer
                .seal(1, &mut again, &mut [], &mut [])
                .await
                .unwrap()
                .is_empty(),
            "cached"
        );
        assert_eq!(again[0].from, a[0].from, "deterministic within an org");
        // A fresh process makes the same token (key version pinned).
        let fresh = OrgSealer::with_transit(
            AddressRules::with_defaults(),
            Transit::with_token(reqwest::Client::new(), &addr, "tidx-org-keys", &token),
            sealer.prefix.clone(),
        );
        let mut c = tx();
        fresh.seal(1, &mut c, &mut [], &mut []).await.unwrap();
        assert_eq!(c[0].from, a[0].from);
        // Only the org's key reverses the sealed address.
        let reader = Transit::with_token(reqwest::Client::new(), &addr, "tidx-org-keys", &token);
        let opened = reader
            .decrypt(&sealer.key(1), &[entries_a[0].1.as_str()])
            .await
            .unwrap();
        assert_eq!(opened[0], member.to_vec());
        assert!(
            reader
                .decrypt(&sealer.key(2), &[entries_a[0].1.as_str()])
                .await
                .is_err()
        );
        let _ = entries_b;
    }

    /// The OpenBao side of the reader contract, against a dev OpenBao: a JWT auth mount that
    /// accepts only key-service tokens (audience `openbao:tidx`, bound to this chain, `org` claim
    /// mapped), and a templated policy giving each login HMAC and decrypt on its own org's key
    /// only. A caller's own org access token never logs in.
    #[tokio::test]
    async fn an_org_token_unlocks_only_its_own_org_key() {
        use p256::{
            ecdsa::{Signature, SigningKey, signature::Signer as _},
            pkcs8::{EncodePublicKey, LineEnding},
        };
        let (Ok(addr), Ok(root)) = (
            std::env::var("TIDX_TEST_BAO_ADDR"),
            std::env::var("TIDX_TEST_BAO_TOKEN"),
        ) else {
            return;
        };
        let http = reqwest::Client::new();
        let admin = |method: reqwest::Method, path: String, body: Value| {
            let (http, addr, root) = (http.clone(), addr.clone(), root.clone());
            async move {
                let r = http
                    .request(method, format!("{addr}/v1/{path}"))
                    .header("X-Vault-Token", root)
                    .json(&body)
                    .send()
                    .await
                    .unwrap();
                let status = r.status();
                let body: Value = r.json().await.unwrap_or_default();
                assert!(status.is_success(), "{path}: {status} {body}");
                body
            }
        };
        let run = std::process::id();
        let mount = format!("jwt-tidx-test-{run}");
        let chain = 777_000 + u64::from(run % 1000);
        let prefix = format!("tidx-contract-{run}-");
        let key = SigningKey::from_slice(&[9u8; 32]).unwrap();
        let pem = key
            .verifying_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap();
        admin(
            reqwest::Method::POST,
            format!("sys/auth/{mount}"),
            json!({ "type": "jwt" }),
        )
        .await;
        admin(
            reqwest::Method::POST,
            format!("auth/{mount}/config"),
            json!({ "jwt_validation_pubkeys": [pem], "bound_issuer": "https://api.example" }),
        )
        .await;
        let auths = admin(reqwest::Method::GET, "sys/auth".into(), json!({})).await;
        let accessor = auths["data"][format!("{mount}/")]["accessor"]
            .as_str()
            .unwrap()
            .to_owned();
        let policy = format!(
            "path \"tidx-org-keys/hmac/{prefix}org-{{{{identity.entity.aliases.{accessor}.metadata.org}}}}\" {{ capabilities = [\"update\"] }}\n\
             path \"tidx-org-keys/hmac/{prefix}org-{{{{identity.entity.aliases.{accessor}.metadata.org}}}}/*\" {{ capabilities = [\"update\"] }}\n\
             path \"tidx-org-keys/decrypt/{prefix}org-{{{{identity.entity.aliases.{accessor}.metadata.org}}}}\" {{ capabilities = [\"update\"] }}\n"
        );
        admin(
            reqwest::Method::PUT,
            format!("sys/policies/acl/{mount}-reader"),
            json!({ "policy": policy }),
        )
        .await;
        admin(
            reqwest::Method::POST,
            format!("auth/{mount}/role/reader"),
            json!({
                "role_type": "jwt",
                "user_claim": "tenant",
                "bound_audiences": ["openbao:tidx"],
                "bound_claims": { "chain": chain.to_string() },
                "claim_mappings": { "org": "org" },
                "token_policies": [format!("{mount}-reader")],
                "token_no_default_policy": true,
                "token_ttl": 300,
            }),
        )
        .await;
        // The writer makes both orgs' keys and seals one address under each.
        let writer = Transit::with_token(http.clone(), &addr, "tidx-org-keys", &root);
        let sealer = OrgSealer::with_transit(AddressRules::with_defaults(), writer, prefix.clone());
        let member = [0x31u8; 20];
        let mut one = vec![TxRow {
            from: member.to_vec(),
            ..TxRow::default()
        }];
        let mut two = one.clone();
        let sealed_one = sealer.seal(1, &mut one, &mut [], &mut []).await.unwrap();
        let sealed_two = sealer.seal(2, &mut two, &mut [], &mut []).await.unwrap();

        let token = |org: &str, aud: Value, sub: &str, chain: u64| {
            let b64 =
                |v: &Value| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.to_string());
            let now = chrono::Utc::now().timestamp();
            let header = json!({ "typ": "at+jwt", "alg": "ES256", "kid": "k1" });
            let claims = json!({ "iss": "https://api.example", "sub": sub, "tenant": format!("{chain}:{org}:{sub}"), "chain": chain.to_string(), "aud": aud, "org": org,
                "iat": now, "nbf": now, "exp": now + 300 });
            let input = format!("{}.{}", b64(&header), b64(&claims));
            let sig: Signature = key.sign(input.as_bytes());
            format!(
                "{input}.{}",
                base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig.to_bytes())
            )
        };
        let (reader, _) = Transit::login_with(
            http.clone(),
            &addr,
            "tidx-org-keys",
            &mount,
            "reader",
            &token("1", json!("openbao:tidx"), "key_a", chain),
        )
        .await
        .unwrap();
        // Org 1's login reverses org 1's sealed address and makes org 1's tokens ...
        let opened = reader
            .decrypt(&sealer.key(1), &[sealed_one[0].1.as_str()])
            .await
            .unwrap();
        assert_eq!(opened[0], member.to_vec());
        let hmac = reader
            .hmac(&sealer.key(1), &[member.as_slice()])
            .await
            .unwrap();
        assert_eq!(
            token_of(&hmac[0]).to_vec(),
            one[0].from,
            "the reader's tokens match the stored ones"
        );
        // ... and nothing of org 2's.
        assert!(
            reader
                .decrypt(&sealer.key(2), &[sealed_two[0].1.as_str()])
                .await
                .is_err()
        );
        assert!(
            reader
                .hmac(&sealer.key(2), &[member.as_slice()])
                .await
                .is_err()
        );
        // A caller's own org token (no OpenBao audience), or a key-service token for another
        // chain, cannot log in.
        let only_org = json!(format!("tidx:{chain}:org:1"));
        assert!(
            Transit::login_with(
                http.clone(),
                &addr,
                "tidx-org-keys",
                &mount,
                "reader",
                &token("1", only_org, "key_a", chain)
            )
            .await
            .is_err()
        );
        assert!(
            Transit::login_with(
                http.clone(),
                &addr,
                "tidx-org-keys",
                &mount,
                "reader",
                &token("1", json!("openbao:tidx"), "key_b", chain + 1)
            )
            .await
            .is_err()
        );
        // The writer has no decrypt in production; here it is root, so this only shows the
        // reader's own limits.
    }
}
