//! Tenant-scoped queries: a `/query` request bearing an access token from the configured issuer
//! runs under the token's org role, inside that org's schema, in a read-only transaction.
//!
//! Tokens are RFC 9068 JWT access tokens (`typ: at+jwt`, ES256) from an OAuth 2.0 Token
//! Exchange (RFC 8693) issuer, checked against its JWKS: issuer, expiry, and an audience of
//! exactly `tidx:<chain_id>:org:<org>` for the queried chain and the token's `org` claim. tidx
//! trusts the token, not whoever forwards it, so a proxy in front of it can only use tokens
//! clients were issued, for minutes each.
//!
//! The token also names the reader the tenant is bound to (`reader`, an address). Each query first
//! checks it against ZoneIdentity (`zone_identity.assert_reader`), so a reader the org revokes on
//! chain loses access at its next query, not when its token expires. With sealed copies
//! (`[chains.orgs.seal]`), identity state holds only zone tokens, so the check runs inside the
//! org's own session instead: the reader's token under the org's key, made with the caller's own
//! OpenBao login, must be in `org_<n>.readers`, which sync rewrites whenever ZoneIdentity changes
//! (see [`sealed_session_setup`]).
//!
//! Isolation is enforced by PostgreSQL too: the query runs after `SET LOCAL ROLE` to the org's
//! read-only role (`tidx_<chain>_org_<n>_ro`, provisioned by `[chains.orgs]`), which can read
//! its own schema and nothing else.
//!
//! `[http.tenant_auth]`: `issuer`, `jwks_url`, `require_token` (refuse requests without a
//! token; default false) and `refresh_secs` (JWKS refresh, default 300).

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use p256::{
    EncodedPoint,
    ecdsa::{Signature, VerifyingKey, signature::Verifier as _},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{OnceLock, RwLock},
    time::Duration,
};

/// `[http.tenant_auth]`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TenantAuthConfig {
    /// The token issuer (`iss`).
    pub issuer: String,
    /// Where the issuer publishes its signing keys.
    pub jwks_url: String,
    /// Refuse `/query` requests that carry no token (default false).
    #[serde(default)]
    pub require_token: bool,
    /// How often to refetch the keys, in seconds (default 300).
    #[serde(default = "default_refresh")]
    pub refresh_secs: u64,
}

fn default_refresh() -> u64 {
    300
}

/// The longest token lifetime accepted.
const MAX_TTL_SECS: i64 = 600;
const LEEWAY_SECS: i64 = 5;

/// A verified token's tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tenant {
    /// The org id (TIP-1180 ZoneIdentity org).
    pub org: i64,
    /// The token's subject, for logs.
    pub subject: String,
    /// The reader the tenant is bound to: `0x` + 40 lowercase hex.
    pub reader: String,
}

struct State {
    config: TenantAuthConfig,
    /// chain id -> chain slug, for chains with per-org projection.
    chains: HashMap<u64, String>,
    /// chain id -> its seal, for chains whose org copies are sealed.
    seals: HashMap<u64, std::sync::Arc<TenantSeal>>,
    keys: RwLock<HashMap<String, VerifyingKey>>,
}

static STATE: OnceLock<State> = OnceLock::new();

/// Turns tenant auth on for this process, for the chains (id, slug) that project orgs.
pub fn configure(config: TenantAuthConfig, chains: impl IntoIterator<Item = (u64, String)>) {
    configure_sealed(config, chains, std::iter::empty());
}

/// [`configure`], with the seals of the chains whose org copies are sealed.
pub fn configure_sealed(
    config: TenantAuthConfig,
    chains: impl IntoIterator<Item = (u64, String)>,
    seals: impl IntoIterator<Item = (u64, TenantSeal)>,
) {
    let _ = STATE.set(State {
        config,
        chains: chains.into_iter().collect(),
        seals: seals
            .into_iter()
            .map(|(id, seal)| (id, std::sync::Arc::new(seal)))
            .collect(),
        keys: RwLock::default(),
    });
}

/// The chain's seal, when its org copies are sealed.
pub fn seal_for(chain_id: u64) -> Option<std::sync::Arc<TenantSeal>> {
    STATE.get().and_then(|s| s.seals.get(&chain_id).cloned())
}

/// Whether tenant auth is on.
pub fn enabled() -> bool {
    STATE.get().is_some()
}

/// Whether requests without a token are refused.
pub fn require_token() -> bool {
    STATE.get().is_some_and(|s| s.config.require_token)
}

/// Fetches the issuer's keys once. A fetch that yields no usable key keeps the previous keys.
pub async fn refresh(client: &reqwest::Client) -> anyhow::Result<usize> {
    let Some(state) = STATE.get() else {
        return Ok(0);
    };
    let jwks: Value = client
        .get(&state.config.jwks_url)
        .timeout(Duration::from_secs(10))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let keys = parse_jwks(&jwks)?;
    let count = keys.len();
    *state.keys.write().expect("not poisoned") = keys;
    Ok(count)
}

/// Refreshes the keys now and then every `refresh_secs`, logging failures.
pub fn spawn_refresh(client: reqwest::Client) {
    let Some(state) = STATE.get() else { return };
    let every = Duration::from_secs(state.config.refresh_secs.max(10));
    tokio::spawn(async move {
        loop {
            match refresh(&client).await {
                Ok(n) => tracing::debug!(keys = n, "Tenant auth keys refreshed"),
                Err(error) => {
                    tracing::warn!(%error, "Tenant auth key refresh failed; keeping previous keys");
                }
            }
            tokio::time::sleep(every).await;
        }
    });
}

/// The ES256 keys of a JWK Set, by `kid`.
pub fn parse_jwks(jwks: &Value) -> anyhow::Result<HashMap<String, VerifyingKey>> {
    let mut keys = HashMap::new();
    for key in jwks["keys"].as_array().into_iter().flatten() {
        if key["kty"] != "EC" || key["crv"] != "P-256" || key.get("d").is_some() {
            continue;
        }
        if key
            .get("alg")
            .and_then(Value::as_str)
            .is_some_and(|alg| alg != "ES256")
        {
            continue;
        }
        let (Some(kid), Some(x), Some(y)) =
            (key["kid"].as_str(), key["x"].as_str(), key["y"].as_str())
        else {
            continue;
        };
        let (Ok(x), Ok(y)) = (URL_SAFE_NO_PAD.decode(x), URL_SAFE_NO_PAD.decode(y)) else {
            continue;
        };
        if x.len() != 32 || y.len() != 32 {
            continue;
        }
        let point =
            EncodedPoint::from_affine_coordinates(x.as_slice().into(), y.as_slice().into(), false);
        if let Ok(key) = VerifyingKey::from_encoded_point(&point) {
            keys.insert(kid.to_owned(), key);
        }
    }
    anyhow::ensure!(!keys.is_empty(), "the JWKS has no ES256 key");
    Ok(keys)
}

#[derive(Deserialize)]
struct Claims {
    iss: String,
    #[serde(deserialize_with = "primary_audience")]
    aud: String,
    exp: i64,
    nbf: i64,
    iat: i64,
    sub: String,
    org: String,
    reader: String,
}

/// The token's audience, or the first of its audiences (a token may also be for a key service).
fn primary_audience<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    use serde::de::Error;
    match Value::deserialize(d)? {
        Value::String(aud) => Ok(aud),
        Value::Array(list) => list
            .first()
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| D::Error::custom("empty aud")),
        _ => Err(D::Error::custom("aud is not a string or a list")),
    }
}

/// The chain's slug when it supports tenant queries.
pub fn chain_slug(chain_id: u64) -> Option<String> {
    STATE.get().and_then(|s| s.chains.get(&chain_id).cloned())
}

/// Verifies `token` for `chain_id` at `now` (Unix seconds) with the current keys.
pub fn verify(token: &str, chain_id: u64, now: i64) -> Result<Tenant, String> {
    let state = STATE.get().ok_or("tenant auth is not configured")?;
    let keys = state.keys.read().expect("not poisoned");
    verify_with(token, &state.config.issuer, &keys, chain_id, now)
}

/// [`verify`] against explicit keys.
pub fn verify_with(
    token: &str,
    issuer: &str,
    keys: &HashMap<String, VerifyingKey>,
    chain_id: u64,
    now: i64,
) -> Result<Tenant, String> {
    const INVALID: &str = "invalid access token";
    if token.len() > 8192 {
        return Err(INVALID.into());
    }
    let mut parts = token.split('.');
    let (Some(h), Some(c), Some(s), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(INVALID.into());
    };
    let decode = |part: &str| URL_SAFE_NO_PAD.decode(part).ok();
    let header: Value = decode(h)
        .and_then(|b| serde_json::from_slice(&b).ok())
        .ok_or(INVALID)?;
    if header["typ"] != "at+jwt" || header["alg"] != "ES256" || header.get("crit").is_some() {
        return Err(INVALID.into());
    }
    let key = header["kid"]
        .as_str()
        .and_then(|kid| keys.get(kid))
        .ok_or(INVALID)?;
    let signature = decode(s)
        .and_then(|b| Signature::from_slice(&b).ok())
        .ok_or(INVALID)?;
    key.verify(&token.as_bytes()[..h.len() + 1 + c.len()], &signature)
        .map_err(|_| INVALID)?;
    let claims: Claims = decode(c)
        .and_then(|b| serde_json::from_slice(&b).ok())
        .ok_or(INVALID)?;
    if claims.iss != issuer {
        return Err(INVALID.into());
    }
    if claims.exp <= now - LEEWAY_SECS
        || claims.nbf > now + LEEWAY_SECS
        || claims.exp - claims.iat > MAX_TTL_SECS
    {
        return Err("access token expired or not yet valid".into());
    }
    let org: i64 = claims.org.parse().map_err(|_| INVALID)?;
    if org < 0 || claims.aud != format!("tidx:{chain_id}:org:{org}") {
        return Err("access token is not for this chain and org".into());
    }
    let reader = claims.reader.to_ascii_lowercase();
    let hex = reader.strip_prefix("0x").unwrap_or_default();
    if hex.len() != 40 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(INVALID.into());
    }
    Ok(Tenant {
        org,
        subject: claims.sub,
        reader,
    })
}

/// The access token of an `Authorization: Bearer` or `Authorization: DPoP` header.
pub fn token_from(headers: &axum::http::HeaderMap) -> Option<&str> {
    let value = headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?;
    let (scheme, token) = value.split_once(' ')?;
    (scheme.eq_ignore_ascii_case("bearer") || scheme.eq_ignore_ascii_case("dpop"))
        .then(|| token.trim())
        .filter(|t| !t.is_empty())
}

/// The org's read-only role name.
pub fn org_role(slug: &str, org: i64) -> String {
    format!("tidx_{slug}_org_{org}_ro")
}

/// Statements that confine a transaction to the tenant: read-only, its reader still allowed by
/// ZoneIdentity, the org role, its schema. The reader was checked to be hex by verify.
pub fn session_setup(slug: &str, tenant: &Tenant) -> Vec<String> {
    let org = tenant.org;
    let role = org_role(slug, org).replace('"', "\"\"");
    let reader: String = tenant
        .reader
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .collect();
    vec![
        "SET TRANSACTION READ ONLY".to_owned(),
        format!("SELECT zone_identity.assert_reader({org}, '{reader}')"),
        format!("SET LOCAL ROLE \"{role}\""),
        format!("SET LOCAL search_path = org_{org}, public"),
    ]
}

/// [`session_setup`] for a sealed chain: the reader is checked by `reader_token`, its token under
/// the org's key (see [`TenantSeal::reader_token`]), against the org's own `readers`, as the org
/// role.
pub fn sealed_session_setup(slug: &str, tenant: &Tenant, reader_token: &[u8; 20]) -> Vec<String> {
    let org = tenant.org;
    let role = org_role(slug, org).replace('"', "\"\"");
    vec![
        "SET TRANSACTION READ ONLY".to_owned(),
        format!("SET LOCAL ROLE \"{role}\""),
        format!("SET LOCAL search_path = org_{org}, public"),
        format!(
            "SELECT org_{org}.assert_reader('\\x{}'::bytea)",
            hex::encode(reader_token)
        ),
    ]
}

/// Turns a tenant's tokens back into addresses, and its query's addresses into tokens, through
/// OpenBao with the caller's own access token (`[chains.orgs.seal]`).
pub struct TenantSeal {
    config: crate::sync::org_seal::SealConfig,
    prefix: String,
    rules: crate::address_rules::AddressRules,
    http: reqwest::Client,
    logins: std::sync::Mutex<HashMap<[u8; 32], Login>>,
}

impl std::fmt::Debug for TenantSeal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantSeal")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

const LOGINS_MAX: usize = 10_000;

/// A caller's OpenBao login and when to stop reusing it.
type Login = (
    std::sync::Arc<crate::sync::org_seal::Transit>,
    std::time::Instant,
);

impl TenantSeal {
    /// The seal of a chain named `chain_name`.
    pub fn new(
        config: &crate::sync::org_seal::SealConfig,
        chain_name: &str,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            prefix: config.prefix(chain_name),
            rules: crate::address_rules::AddressRules::new(
                &config.events,
                &config.calls,
                &config.keep,
            )?,
            http: config.http()?,
            config: config.clone(),
            logins: std::sync::Mutex::default(),
        })
    }

    fn key(&self, org: i64) -> String {
        format!("{}org-{org}", self.prefix)
    }

    /// An OpenBao client logged in for the caller's `token` (through a key-service token, see
    /// [`crate::sync::org_seal::key_service_token`]), reused while its login lasts.
    async fn reader(
        &self,
        token: &str,
    ) -> anyhow::Result<std::sync::Arc<crate::sync::org_seal::Transit>> {
        let id: [u8; 32] = alloy::primitives::keccak256(token.as_bytes()).0;
        let now = std::time::Instant::now();
        if let Some((client, until)) = self
            .logins
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&id)
            && *until > now
        {
            return Ok(client.clone());
        }
        let key_token =
            crate::sync::org_seal::key_service_token(&self.http, &self.config.key_token_url, token)
                .await?;
        let (client, lease) = crate::sync::org_seal::Transit::login_with(
            self.http.clone(),
            &self.config.transit_addr,
            &self.config.transit_mount,
            &self.config.reader_auth_mount,
            &self.config.reader_auth_role,
            &key_token,
        )
        .await?;
        let client = std::sync::Arc::new(client);
        let mut logins = self.logins.lock().unwrap_or_else(|p| p.into_inner());
        if logins.len() >= LOGINS_MAX {
            logins.retain(|_, (_, until)| *until > now);
            if logins.len() >= LOGINS_MAX {
                logins.clear();
            }
        }
        logins.insert(id, (client.clone(), now + lease * 3 / 4));
        Ok(client)
    }

    /// The token of the tenant's reader under the org's key, made with the caller's own login.
    pub async fn reader_token(
        &self,
        token: &str,
        org: i64,
        reader: &str,
    ) -> anyhow::Result<[u8; 20]> {
        let address: [u8; 20] = hex::decode(reader.trim_start_matches("0x"))
            .ok()
            .and_then(|b| b.try_into().ok())
            .ok_or_else(|| anyhow::anyhow!("reader is not an address"))?;
        let client = self.reader(token).await?;
        let hmac = client.hmac(&self.key(org), &[address.as_slice()]).await?;
        Ok(crate::sync::org_seal::token_of(&hmac[0]))
    }

    /// `sql` with each quoted address literal (`'0x' + 40 hex`, or a 32-byte word holding one)
    /// replaced by the org's token, so filters match the sealed rows.
    pub async fn tokenize_sql(&self, token: &str, org: i64, sql: &str) -> anyhow::Result<String> {
        let literals = address_literals(sql);
        let addresses: Vec<[u8; 20]> = literals
            .iter()
            .map(|l| l.address)
            .filter(|a| !self.rules.kept(a))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        if addresses.is_empty() {
            return Ok(sql.to_owned());
        }
        let reader = self.reader(token).await?;
        let inputs: Vec<&[u8]> = addresses.iter().map(|a| a.as_slice()).collect();
        let hmacs = reader.hmac(&self.key(org), &inputs).await?;
        let tokens: HashMap<[u8; 20], [u8; 20]> = addresses
            .iter()
            .zip(&hmacs)
            .map(|(a, h)| (*a, crate::sync::org_seal::token_of(h)))
            .collect();
        Ok(replace_literals(sql, &literals, &tokens))
    }

    /// Replaces the org's tokens in `result` with the addresses they stand for: looks them up in
    /// the org's address book (inside the tenant's own session) and decrypts them with the
    /// caller's login. Values that are not tokens are left as they are.
    pub async fn open_result(
        &self,
        token: &str,
        org: i64,
        pool: &crate::db::Pool,
        setup: &[String],
        result: &mut crate::service::QueryResult,
    ) -> anyhow::Result<()> {
        let mut candidates = std::collections::BTreeSet::new();
        for row in &result.rows {
            for cell in row {
                if let Some((address, _)) = cell.as_str().and_then(cell_address) {
                    candidates.insert(address);
                }
            }
        }
        if candidates.is_empty() {
            return Ok(());
        }
        let tokens: Vec<Vec<u8>> = candidates.iter().map(|t| t.to_vec()).collect();
        let rows = crate::service::query_scoped_internal(
            pool,
            "SELECT token, sealed FROM address_book WHERE token = ANY($1::bytea[])",
            &tokens,
            setup,
        )
        .await?;
        if rows.is_empty() {
            return Ok(());
        }
        let sealed: Vec<&str> = rows.iter().map(|(_, s)| s.as_str()).collect();
        let reader = self.reader(token).await?;
        let opened = reader.decrypt(&self.key(org), &sealed).await?;
        let map: HashMap<[u8; 20], [u8; 20]> = rows
            .iter()
            .zip(opened)
            .filter_map(|((t, _), a)| {
                Some((
                    <[u8; 20]>::try_from(t.as_slice()).ok()?,
                    <[u8; 20]>::try_from(a.as_slice()).ok()?,
                ))
            })
            .collect();
        for row in &mut result.rows {
            for cell in row.iter_mut() {
                let Some((tok, padded)) = cell.as_str().and_then(cell_address) else {
                    continue;
                };
                if let Some(address) = map.get(&tok) {
                    let hex = hex::encode(address);
                    *cell = Value::String(if padded {
                        format!("0x{}{hex}", "0".repeat(24))
                    } else {
                        format!("0x{hex}")
                    });
                }
            }
        }
        Ok(())
    }
}

/// A quoted address literal in SQL: its byte range (inside the quotes), the address, and whether
/// it was written as a 32-byte word.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Literal {
    start: usize,
    end: usize,
    address: [u8; 20],
    word: bool,
}

fn address_literals(sql: &str) -> Vec<Literal> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i + 3 < bytes.len() {
        if bytes[i] == b'\''
            && bytes[i + 1] == b'0'
            && (bytes[i + 2] == b'x' || bytes[i + 2] == b'X')
        {
            let start = i + 1;
            let mut j = i + 3;
            while j < bytes.len() && bytes[j].is_ascii_hexdigit() {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b'\'' {
                let hex = &sql[i + 3..j];
                let parsed = match hex.len() {
                    40 => hex::decode(hex).ok().map(|b| (b, false)),
                    64 if hex[..24].bytes().all(|c| c == b'0') => {
                        hex::decode(&hex[24..]).ok().map(|b| (b, true))
                    }
                    _ => None,
                };
                if let Some((b, word)) = parsed
                    && let Ok(address) = <[u8; 20]>::try_from(b.as_slice())
                {
                    out.push(Literal {
                        start,
                        end: j,
                        address,
                        word,
                    });
                }
                i = j + 1;
                continue;
            }
        }
        i += 1;
    }
    out
}

fn replace_literals(
    sql: &str,
    literals: &[Literal],
    tokens: &HashMap<[u8; 20], [u8; 20]>,
) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut at = 0;
    for literal in literals {
        let Some(token) = tokens.get(&literal.address) else {
            continue;
        };
        out.push_str(&sql[at..literal.start]);
        let hex = hex::encode(token);
        out.push_str(&if literal.word {
            format!("0x{}{hex}", "0".repeat(24))
        } else {
            format!("0x{hex}")
        });
        at = literal.end;
    }
    out.push_str(&sql[at..]);
    out
}

/// A result cell that may hold a token: `0x` + 40 hex, or a 32-byte word holding 20 bytes.
fn cell_address(cell: &str) -> Option<([u8; 20], bool)> {
    let hex = cell.strip_prefix("0x")?;
    let (hex, padded) = match hex.len() {
        40 => (hex, false),
        64 if hex[..24].bytes().all(|c| c == b'0') => (&hex[24..], true),
        _ => return None,
    };
    let bytes = hex::decode(hex).ok()?;
    Some((bytes.try_into().ok()?, padded))
}

#[cfg(test)]
mod seal_tests {
    use super::*;

    #[test]
    fn finds_and_replaces_address_literals() {
        let a = "ab".repeat(20);
        let sql = format!(
            "SELECT * FROM txs WHERE \"from\" = '0x{a}' OR topic1 = '0x{}{a}' OR x = '0x12' OR y = 'abc'",
            "0".repeat(24)
        );
        let literals = address_literals(&sql);
        assert_eq!(literals.len(), 2);
        assert!(!literals[0].word && literals[1].word);
        let tokens = HashMap::from([([0xab; 20], [0xcd; 20])]);
        let out = replace_literals(&sql, &literals, &tokens);
        let t = "cd".repeat(20);
        assert!(out.contains(&format!("'0x{t}'")));
        assert!(out.contains(&format!("'0x{}{t}'", "0".repeat(24))));
        assert!(out.contains("'0x12'") && out.contains("'abc'"));
        assert!(!out.contains(&a));
    }

    #[test]
    fn recognizes_token_cells() {
        let t = "cd".repeat(20);
        assert_eq!(cell_address(&format!("0x{t}")), Some(([0xcd; 20], false)));
        assert_eq!(
            cell_address(&format!("0x{}{t}", "0".repeat(24))),
            Some(([0xcd; 20], true))
        );
        assert_eq!(cell_address("0x12"), None);
        assert_eq!(cell_address(&format!("0x{}", "11".repeat(32))), None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use p256::ecdsa::{SigningKey, signature::Signer as _};
    use serde_json::json;

    const NOW: i64 = 1_800_000_000;
    const ISS: &str = "https://issuer.example";
    const READER: &str = "0xABABABABABABABABABABABABABABABABABABABAB";

    fn key() -> SigningKey {
        SigningKey::from_slice(&[7u8; 32]).unwrap()
    }

    fn keys() -> HashMap<String, VerifyingKey> {
        HashMap::from([("k1".to_owned(), *key().verifying_key())])
    }

    fn token(header: Value, claims: Value) -> String {
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let sig: Signature = key().sign(input.as_bytes());
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.to_bytes()))
    }

    fn claims(aud: &str, org: &str) -> Value {
        json!({ "iss": ISS, "aud": aud, "exp": NOW + 300, "nbf": NOW, "iat": NOW, "sub": "key_1", "org": org, "reader": READER })
    }

    fn header() -> Value {
        json!({ "typ": "at+jwt", "alg": "ES256", "kid": "k1" })
    }

    #[test]
    fn accepts_a_list_audience_by_its_first_element() {
        let mut c = claims("tidx:4217:org:7", "7");
        c["aud"] = json!(["tidx:4217:org:7", "openbao:tidx"]);
        assert_eq!(
            verify_with(&token(header(), c), ISS, &keys(), 4217, NOW)
                .unwrap()
                .org,
            7
        );
        let mut other_first = claims("tidx:4217:org:7", "7");
        other_first["aud"] = json!(["openbao:tidx", "tidx:4217:org:7"]);
        assert!(verify_with(&token(header(), other_first), ISS, &keys(), 4217, NOW).is_err());
    }

    #[test]
    fn accepts_a_token_for_this_chain_and_org() {
        let t = token(header(), claims("tidx:4217:org:7", "7"));
        assert_eq!(
            verify_with(&t, ISS, &keys(), 4217, NOW).unwrap(),
            Tenant {
                org: 7,
                subject: "key_1".into(),
                reader: READER.to_ascii_lowercase(),
            }
        );
        for bad in [
            "",
            "0x12",
            "abababababababababababababababababababab",
            "0xzz",
        ] {
            let mut c = claims("tidx:4217:org:7", "7");
            c["reader"] = json!(bad);
            assert!(
                verify_with(&token(header(), c), ISS, &keys(), 4217, NOW).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn refuses_other_chains_orgs_issuers_and_times() {
        let t = token(header(), claims("tidx:4217:org:7", "7"));
        assert!(
            verify_with(&t, ISS, &keys(), 4218, NOW).is_err(),
            "other chain"
        );
        assert!(
            verify_with(&t, "https://other", &keys(), 4217, NOW).is_err(),
            "other issuer"
        );
        assert!(
            verify_with(&t, ISS, &keys(), 4217, NOW + 306).is_err(),
            "expired"
        );
        assert!(
            verify_with(&t, ISS, &keys(), 4217, NOW - 10).is_err(),
            "not yet valid"
        );
        // The org claim must match the audience.
        let mismatch = token(header(), claims("tidx:4217:org:7", "8"));
        assert!(verify_with(&mismatch, ISS, &keys(), 4217, NOW).is_err());
        // A lifetime above the limit.
        let mut long = claims("tidx:4217:org:7", "7");
        long["exp"] = json!(NOW + 3600);
        assert!(verify_with(&token(header(), long), ISS, &keys(), 4217, NOW).is_err());
    }

    #[test]
    fn refuses_bad_headers_keys_and_signatures() {
        let c = claims("tidx:4217:org:7", "7");
        for h in [
            json!({ "typ": "JWT", "alg": "ES256", "kid": "k1" }),
            json!({ "typ": "at+jwt", "alg": "HS256", "kid": "k1" }),
            json!({ "typ": "at+jwt", "alg": "none", "kid": "k1" }),
            json!({ "typ": "at+jwt", "alg": "ES256", "kid": "unknown" }),
            json!({ "typ": "at+jwt", "alg": "ES256", "kid": "k1", "crit": ["x"] }),
        ] {
            assert!(
                verify_with(&token(h.clone(), c.clone()), ISS, &keys(), 4217, NOW).is_err(),
                "{h}"
            );
        }
        let mut t = token(header(), c);
        t.replace_range(t.len() - 4.., "AAAA");
        assert!(verify_with(&t, ISS, &keys(), 4217, NOW).is_err());
        assert!(verify_with("a.b", ISS, &keys(), 4217, NOW).is_err());
    }

    #[test]
    fn reads_jwks_and_bearer_tokens() {
        let point = key().verifying_key().to_encoded_point(false);
        let jwks = json!({ "keys": [
            { "kty": "EC", "crv": "P-256", "kid": "k1", "alg": "ES256",
              "x": URL_SAFE_NO_PAD.encode(point.x().unwrap()), "y": URL_SAFE_NO_PAD.encode(point.y().unwrap()) },
            { "kty": "RSA", "kid": "r1", "n": "x", "e": "AQAB" },
        ]});
        let parsed = parse_jwks(&jwks).unwrap();
        assert_eq!(parsed.len(), 1);
        assert!(parse_jwks(&json!({ "keys": [] })).is_err());
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("authorization", "DPoP abc".parse().unwrap());
        assert_eq!(token_from(&headers), Some("abc"));
        headers.insert("authorization", "Basic abc".parse().unwrap());
        assert_eq!(token_from(&headers), None);
    }

    #[test]
    fn sealed_session_checks_the_reader_token_as_the_org() {
        let tenant = Tenant {
            org: 7,
            subject: "s".into(),
            reader: format!("0x{}", "ab".repeat(20)),
        };
        let setup = sealed_session_setup("zone_internal", &tenant, &[0xcd; 20]);
        assert_eq!(
            setup,
            vec![
                "SET TRANSACTION READ ONLY".to_owned(),
                "SET LOCAL ROLE \"tidx_zone_internal_org_7_ro\"".to_owned(),
                "SET LOCAL search_path = org_7, public".to_owned(),
                format!(
                    "SELECT org_7.assert_reader('\\x{}'::bytea)",
                    "cd".repeat(20)
                ),
            ]
        );
        assert!(
            !setup.iter().any(|s| s.contains(&"ab".repeat(20))),
            "the reader's address is never sent to the database"
        );
    }

    #[test]
    fn session_confines_to_the_org() {
        let tenant = Tenant {
            org: 7,
            subject: "s".into(),
            reader: format!("0x{}", "ab".repeat(20)),
        };
        assert_eq!(
            session_setup("zone_internal", &tenant),
            vec![
                "SET TRANSACTION READ ONLY".to_owned(),
                format!(
                    "SELECT zone_identity.assert_reader(7, '0x{}')",
                    "ab".repeat(20)
                ),
                "SET LOCAL ROLE \"tidx_zone_internal_org_7_ro\"".to_owned(),
                "SET LOCAL search_path = org_7, public".to_owned(),
            ]
        );
    }
}
