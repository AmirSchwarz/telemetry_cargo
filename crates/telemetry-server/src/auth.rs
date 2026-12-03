use axum::http::{header, HeaderMap};
use ring::{hmac, rand};
use std::sync::OnceLock;

const TOKEN_BYTES: usize = 32;
// Public domain separator. Security comes from an independently random token.
const HASH_DOMAIN: &[u8] = b"telemetry-server/ingestion-token/v1";

pub(crate) type TokenDigest = [u8; TOKEN_BYTES];

pub struct TokenHash(TokenDigest);

impl TokenHash {
    pub fn parse(hex: &str) -> Option<Self> {
        decode_hex(hex).map(Self)
    }

    pub fn digest(&self) -> TokenDigest {
        self.0
    }

    pub fn presented_digest(headers: &HeaderMap) -> Option<TokenDigest> {
        let mut values = headers.get_all(header::AUTHORIZATION).iter();
        let value = values.next()?.to_str().ok()?;
        let (scheme, token) = value.split_once(' ')?;
        (values.next().is_none()
            && scheme.eq_ignore_ascii_case("bearer")
            && token.len() == TOKEN_BYTES * 2
            && token.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| token_digest(token))
    }
}

pub fn generate_token() -> Result<(String, String), &'static str> {
    let source = rand::SystemRandom::new();
    let mut random = [0; TOKEN_BYTES];
    rand::SecureRandom::fill(&source, &mut random).map_err(|_| "token generation failed")?;
    let token = encode_hex(&random);
    let digest = token_digest(&token);
    Ok((token, encode_hex(&digest)))
}

fn token_digest(token: &str) -> TokenDigest {
    static HASH_KEY: OnceLock<hmac::Key> = OnceLock::new();
    let key = HASH_KEY.get_or_init(|| hmac::Key::new(hmac::HMAC_SHA256, HASH_DOMAIN));
    let tag = hmac::sign(key, token.as_bytes());
    tag.as_ref()
        .try_into()
        .expect("a SHA-256 tag contains 32 bytes")
}

pub(crate) fn encode_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    hex
}

fn decode_hex(hex: &str) -> Option<TokenDigest> {
    if hex.len() != TOKEN_BYTES * 2 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut bytes = [0; TOKEN_BYTES];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn computes_the_persisted_digest_only_for_a_single_well_formed_bearer() {
        let (token, encoded_digest) = generate_token().unwrap();
        let valid = HeaderValue::from_str(&format!("bEaReR {token}")).unwrap();
        let mut headers = HeaderMap::new();
        assert!(TokenHash::presented_digest(&headers).is_none());
        headers.insert(header::AUTHORIZATION, valid.clone());
        assert_eq!(
            TokenHash::presented_digest(&headers),
            TokenHash::parse(&encoded_digest).map(|hash| hash.digest()),
        );
        headers.append(header::AUTHORIZATION, valid);
        assert!(TokenHash::presented_digest(&headers).is_none());

        for invalid in [
            format!("Basic {token}"),
            format!("Bearer  {token}"),
            format!("Bearer {token} "),
            format!("Bearer {}", "g".repeat(64)),
            format!("Bearer {}", "a".repeat(63)),
        ] {
            headers.insert(
                header::AUTHORIZATION,
                HeaderValue::from_str(&invalid).unwrap(),
            );
            assert!(TokenHash::presented_digest(&headers).is_none());
        }
    }
}
