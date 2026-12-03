use crate::auth::encode_hex;
use axum::http::{header, HeaderMap};
use ring::{hmac, rand};
use std::sync::OnceLock;

const TOKEN_BYTES: usize = 32;
const TOKEN_PREFIX: &str = "admin_";
const HASH_DOMAIN: &[u8] = b"telemetry-server/admin-api-token/v1";

pub(crate) struct AdminApiKey([u8; TOKEN_BYTES]);

/// Proof that the caller presented the dedicated admin API bearer.
pub(crate) struct AdminApiGrant {
    _private: (),
}

impl AdminApiKey {
    pub(crate) fn parse(hash: &str) -> Option<Self> {
        if !is_token_hex(hash) {
            return None;
        }
        let mut digest = [0; TOKEN_BYTES];
        for (index, byte) in digest.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hash[index * 2..index * 2 + 2], 16).ok()?;
        }
        Some(Self(digest))
    }

    pub(crate) fn authorize(&self, headers: &HeaderMap) -> Option<AdminApiGrant> {
        let mut values = headers.get_all(header::AUTHORIZATION).iter();
        let value = values.next()?.to_str().ok()?;
        let (scheme, token) = value.split_once(' ')?;
        if values.next().is_some()
            || !scheme.eq_ignore_ascii_case("bearer")
            || !is_token_hex(token.strip_prefix(TOKEN_PREFIX)?)
        {
            return None;
        }
        hmac::verify(hash_key(), token.as_bytes(), &self.0).ok()?;
        Some(AdminApiGrant { _private: () })
    }
}

pub(crate) fn generate_token() -> Result<(String, String), &'static str> {
    let source = rand::SystemRandom::new();
    let mut random = [0; TOKEN_BYTES];
    rand::SecureRandom::fill(&source, &mut random)
        .map_err(|_| "admin API token generation failed")?;
    let token = format!("{TOKEN_PREFIX}{}", encode_hex(&random));
    let digest = hmac::sign(hash_key(), token.as_bytes());
    Ok((token, encode_hex(digest.as_ref())))
}

fn is_token_hex(value: &str) -> bool {
    value.len() == TOKEN_BYTES * 2 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn hash_key() -> &'static hmac::Key {
    static HASH_KEY: OnceLock<hmac::Key> = OnceLock::new();
    HASH_KEY.get_or_init(|| hmac::Key::new(hmac::HMAC_SHA256, HASH_DOMAIN))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn bearer(token: &str) -> HeaderValue {
        HeaderValue::from_str(&format!("bEaReR {token}")).unwrap()
    }

    #[test]
    fn authenticates_only_the_matching_admin_api_bearer() {
        let (token, hash) = generate_token().unwrap();
        let api = AdminApiKey::parse(&hash).unwrap();
        let mut headers = HeaderMap::new();
        assert!(api.authorize(&headers).is_none());
        headers.insert(header::COOKIE, HeaderValue::from_str(&token).unwrap());
        assert!(api.authorize(&headers).is_none());
        headers.insert(header::AUTHORIZATION, bearer(&token));
        assert!(api.authorize(&headers).is_some());
        assert!(crate::auth::TokenHash::presented_digest(&headers).is_none());

        let (service_token, service_hash) = crate::auth::generate_token().unwrap();
        let (other_admin_token, _) = generate_token().unwrap();
        for wrong in [&service_token, &other_admin_token, &hash] {
            headers.insert(header::AUTHORIZATION, bearer(wrong));
            assert!(api.authorize(&headers).is_none());
        }
        let other_api = AdminApiKey::parse(&service_hash).unwrap();
        headers.insert(header::AUTHORIZATION, bearer(&token));
        assert!(other_api.authorize(&headers).is_none());
    }

    #[test]
    fn rejects_ambiguous_or_malformed_authorization() {
        let (token, hash) = generate_token().unwrap();
        let api = AdminApiKey::parse(&hash).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, bearer(&token));
        headers.append(header::AUTHORIZATION, bearer(&token));
        assert!(api.authorize(&headers).is_none());
        for invalid in [
            format!("Basic {token}"),
            format!("Bearer  {token}"),
            format!("Bearer {token} "),
            format!("Bearer {token}, Bearer {token}"),
            format!("Bearer {TOKEN_PREFIX}{}", "g".repeat(64)),
        ] {
            headers.insert(
                header::AUTHORIZATION,
                HeaderValue::from_str(&invalid).unwrap(),
            );
            assert!(api.authorize(&headers).is_none());
        }
        assert!(AdminApiKey::parse(&token).is_none());
        assert!(AdminApiKey::parse(&hash[..63]).is_none());
        assert!(AdminApiKey::parse(&"g".repeat(64)).is_none());
    }
}
