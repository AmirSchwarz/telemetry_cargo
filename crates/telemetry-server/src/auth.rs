use axum::http::{header, HeaderMap};
use ring::{hmac, rand};

const TOKEN_BYTES: usize = 32;
// Public domain separator. Security comes from an independently random token.
const HASH_DOMAIN: &[u8] = b"telemetry-server/ingestion-token/v1";

pub struct TokenHash {
    key: hmac::Key,
    expected: [u8; TOKEN_BYTES],
}

impl TokenHash {
    pub fn parse(hex: &str) -> Option<Self> {
        Some(Self::from_digest(decode_hex(hex)?))
    }

    pub fn from_digest(expected: [u8; TOKEN_BYTES]) -> Self {
        Self {
            key: hash_key(),
            expected,
        }
    }

    pub fn digest(&self) -> [u8; TOKEN_BYTES] {
        self.expected
    }

    pub fn accepts(&self, headers: &HeaderMap) -> bool {
        let mut values = headers.get_all(header::AUTHORIZATION).iter();
        let Some(value) = values.next().and_then(|value| value.to_str().ok()) else {
            return false;
        };
        let Some((scheme, token)) = value.split_once(' ') else {
            return false;
        };
        values.next().is_none()
            && scheme.eq_ignore_ascii_case("bearer")
            && token.len() == TOKEN_BYTES * 2
            && token.bytes().all(|byte| byte.is_ascii_hexdigit())
            && hmac::verify(&self.key, token.as_bytes(), &self.expected).is_ok()
    }
}

pub fn generate_token() -> Result<(String, String), &'static str> {
    let source = rand::SystemRandom::new();
    let mut random = [0; TOKEN_BYTES];
    rand::SecureRandom::fill(&source, &mut random).map_err(|_| "token generation failed")?;
    let token = encode_hex(&random);
    let digest = hmac::sign(&hash_key(), token.as_bytes());
    Ok((token, encode_hex(digest.as_ref())))
}

fn hash_key() -> hmac::Key {
    hmac::Key::new(hmac::HMAC_SHA256, HASH_DOMAIN)
}

pub(crate) fn encode_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    hex
}

fn decode_hex(hex: &str) -> Option<[u8; TOKEN_BYTES]> {
    if hex.len() != TOKEN_BYTES * 2 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut bytes = [0; TOKEN_BYTES];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(bytes)
}
