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
//! chain loses access at its next query, not when its token expires.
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
    keys: RwLock<HashMap<String, VerifyingKey>>,
}

static STATE: OnceLock<State> = OnceLock::new();

/// Turns tenant auth on for this process, for the chains (id, slug) that project orgs.
pub fn configure(config: TenantAuthConfig, chains: impl IntoIterator<Item = (u64, String)>) {
    let _ = STATE.set(State {
        config,
        chains: chains.into_iter().collect(),
        keys: RwLock::default(),
    });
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
    aud: String,
    exp: i64,
    nbf: i64,
    iat: i64,
    sub: String,
    org: String,
    reader: String,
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
