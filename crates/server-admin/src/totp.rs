use crate::AdminError;
use ring::hmac;
use rusqlite::Transaction;

const STEP_SECONDS: u64 = 30;
const SIX_DIGITS: u32 = 1_000_000;
const MIN_SEED_BYTES: usize = 16;
const MAX_SEED_BYTES: usize = 64;

pub(super) struct Totp {
    code_key: hmac::Key,
    verify_key: hmac::Key,
}

impl Totp {
    pub(super) fn from_base32(seed: &str) -> Result<Self, AdminError> {
        let bytes = decode_base32(seed).ok_or(AdminError::InvalidTotpSeed)?;
        Ok(Self {
            code_key: hmac::Key::new(hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, &bytes),
            verify_key: hmac::Key::new(hmac::HMAC_SHA256, &bytes),
        })
    }

    /// Check every candidate in the current adjacent-step window. Compare
    /// valid-length codes through ring's constant-time HMAC verification.
    pub(super) fn matching_counter(&self, code: &str, now_seconds: u64) -> Option<u64> {
        if code.len() != 6 || !code.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let supplied = hmac::sign(&self.verify_key, code.as_bytes());
        let counter = now_seconds / STEP_SECONDS;
        let mut matched = None;
        for candidate in [
            counter.checked_sub(1),
            Some(counter),
            counter.checked_add(1),
        ]
        .into_iter()
        .flatten()
        {
            let code = format!("{:06}", self.code(candidate, SIX_DIGITS));
            if hmac::verify(&self.verify_key, code.as_bytes(), supplied.as_ref()).is_ok() {
                matched = Some(candidate);
            }
        }
        matched
    }

    fn code(&self, counter: u64, modulus: u32) -> u32 {
        let signature = hmac::sign(&self.code_key, &counter.to_be_bytes());
        let digest = signature.as_ref();
        let offset = usize::from(digest[digest.len() - 1] & 0x0f);
        let truncated = u32::from_be_bytes(
            digest[offset..offset + 4]
                .try_into()
                .expect("SHA1 dynamic truncation always selects four bytes"),
        ) & 0x7fff_ffff;
        truncated % modulus
    }

    #[cfg(test)]
    pub(super) fn code_at(&self, now_seconds: u64) -> String {
        format!("{:06}", self.code(now_seconds / STEP_SECONDS, SIX_DIGITS))
    }
}

fn decode_base32(seed: &str) -> Option<Vec<u8>> {
    let seed = seed.trim();
    if seed.len() > MAX_SEED_BYTES.div_ceil(5) * 8 {
        return None;
    }
    let raw = seed.trim_end_matches('=');
    let padding = seed.len() - raw.len();
    let remainder = raw.len() % 8;
    if !matches!(remainder, 0 | 2 | 4 | 5 | 7) || (padding > 0 && padding != (8 - remainder) % 8) {
        return None;
    }

    let mut decoded = Vec::with_capacity(raw.len() * 5 / 8);
    let mut buffer = 0u16;
    let mut available = 0u32;
    for byte in raw.bytes() {
        let group = match byte.to_ascii_uppercase() {
            byte @ b'A'..=b'Z' => byte - b'A',
            byte @ b'2'..=b'7' => byte - b'2' + 26,
            _ => return None,
        };
        buffer = (buffer << 5) | u16::from(group);
        available += 5;
        if available >= 8 {
            available -= 8;
            decoded.push((buffer >> available) as u8);
            buffer &= (1 << available) - 1;
        }
    }
    if buffer != 0 || !(MIN_SEED_BYTES..=MAX_SEED_BYTES).contains(&decoded.len()) {
        return None;
    }
    Some(decoded)
}

pub(super) fn configure(transaction: &Transaction<'_>, enabled: bool) -> Result<(), AdminError> {
    let changed = transaction.execute(
        "UPDATE admin_totp_state SET enabled = ?1 WHERE id = 1 AND enabled <> ?1",
        [enabled],
    )?;
    if enabled && changed != 0 {
        transaction.execute("DELETE FROM admin_sessions", [])?;
    }
    Ok(())
}

pub(super) fn enabled(transaction: &Transaction<'_>) -> Result<bool, AdminError> {
    Ok(transaction.query_row(
        "SELECT enabled FROM admin_totp_state WHERE id = 1",
        [],
        |row| row.get(0),
    )?)
}

pub(super) fn consume(transaction: &Transaction<'_>, counter: u64) -> Result<bool, AdminError> {
    Ok(transaction.execute(
        "UPDATE admin_totp_state SET last_counter = ?1 WHERE id = 1 AND enabled = 1
         AND (last_counter IS NULL OR last_counter < ?1)",
        [counter],
    )? == 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEED: &str = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ";

    #[test]
    fn matches_rfc6238_sha1_vectors() {
        let totp = Totp::from_base32(SEED).unwrap();
        for (unix_time, expected) in [
            (59, 94_287_082),
            (1_111_111_109, 7_081_804),
            (1_111_111_111, 14_050_471),
            (1_234_567_890, 89_005_924),
            (2_000_000_000, 69_279_037),
            (20_000_000_000, 65_353_130),
        ] {
            assert_eq!(totp.code(unix_time / STEP_SECONDS, 100_000_000), expected);
        }
        assert_eq!(totp.code_at(59), "287082");
    }

    #[test]
    fn accepts_canonical_seed_encodings_and_rejects_malformed_or_short_seeds() {
        let padded = "GEZDGNBVGY3TQOJQGEZDGNBVGY======";
        assert_eq!(
            decode_base32(padded).as_deref(),
            Some(&b"1234567890123456"[..])
        );
        assert_eq!(
            decode_base32(padded.trim_end_matches('=').to_lowercase().as_str()),
            decode_base32(padded)
        );
        for seed in [
            "MZXW6===",
            "GEZDGNBVGY3TQOJQGEZDGNBVGY=====",
            "GEZDGNBVGY3TQOJQGEZDGNBVGZ======",
            "GEZDGNBVGY3TQOJQGEZDGNBVG8======",
            "GEZDGNBVGY3TQOJQGEZDGNBV GY======",
        ] {
            assert!(matches!(
                Totp::from_base32(seed),
                Err(AdminError::InvalidTotpSeed)
            ));
        }
        assert!(Totp::from_base32(&format!("  {SEED}\n")).is_ok());
    }

    #[test]
    fn limits_skew_and_preserves_leading_zeroes() {
        let totp = Totp::from_base32(SEED).unwrap();
        for timestamp in [270, 300, 330] {
            assert_eq!(
                totp.matching_counter(&totp.code_at(timestamp), 300),
                Some(timestamp / 30)
            );
        }
        assert!(totp.matching_counter(&totp.code_at(240), 300).is_none());
        assert!(totp.matching_counter(&totp.code_at(360), 300).is_none());
        assert!(totp.matching_counter("00a123", 300).is_none());
        assert!(totp.matching_counter("123", 300).is_none());
        assert_eq!(totp.code_at(0), "755224");
        assert_eq!(totp.matching_counter("755224", 0), Some(0));
    }
}
