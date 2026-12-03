//! Versioned upload settings. No change to collection or consent can be encoded.

use serde::{Deserialize, Serialize};

use super::{validate_id, SchemaError};

pub const REMOTE_SETTINGS_SCHEMA_VERSION: u32 = 1;
pub const REMOTE_SETTINGS_PATH: &str = "/v1/config";
pub const MAX_REMOTE_SETTINGS_BYTES: usize = 8 * 1024;
const MAX_TTL_MS: u64 = 24 * 60 * 60 * 1_000;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteSettings {
    pub schema_version: u32,
    pub app_id: String,
    pub revision: u64,
    pub expires_at_unix_ms: u64,
    pub upload_interval_ms: u64,
    pub batch_size: usize,
}

impl RemoteSettings {
    /// Validate schema, app identity, expiry and absolute protocol limits.
    /// The caller also enforces its own local workload limits before applying.
    pub fn validate(&self, expected_app_id: &str, now_unix_ms: u64) -> Result<(), SchemaError> {
        if self.schema_version != REMOTE_SETTINGS_SCHEMA_VERSION || self.revision == 0 {
            return Err(SchemaError("invalid remote settings version or revision"));
        }
        if self.app_id != expected_app_id || validate_id(&self.app_id).is_err() {
            return Err(SchemaError("remote settings app identity mismatch"));
        }
        let ttl = self.expires_at_unix_ms.checked_sub(now_unix_ms);
        if !ttl.is_some_and(|ttl| (1..=MAX_TTL_MS).contains(&ttl)) {
            return Err(SchemaError(
                "remote settings expiry is outside the allowed window",
            ));
        }
        if !(10..=3_600_000).contains(&self.upload_interval_ms)
            || !(1..=1_024).contains(&self.batch_size)
        {
            return Err(SchemaError("remote settings exceed protocol limits"));
        }
        Ok(())
    }

    pub fn decode_json(
        body: &[u8],
        expected_app_id: &str,
        now_unix_ms: u64,
    ) -> Result<Self, SchemaError> {
        if body.len() > MAX_REMOTE_SETTINGS_BYTES {
            return Err(SchemaError("remote settings response exceeds size limit"));
        }
        let settings: Self = serde_json::from_slice(body)
            .map_err(|_| SchemaError("invalid remote settings JSON"))?;
        settings.validate(expected_app_id, now_unix_ms)?;
        Ok(settings)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn rejects_collection_policy_fields_and_checks_bounds() {
        let now = 100;
        let settings = RemoteSettings {
            schema_version: REMOTE_SETTINGS_SCHEMA_VERSION,
            app_id: "example.app".to_owned(),
            revision: 1,
            expires_at_unix_ms: now + MAX_TTL_MS,
            upload_interval_ms: 60_000,
            batch_size: 256,
        };
        let encoded = serde_json::to_vec(&settings).unwrap();
        assert_eq!(
            RemoteSettings::decode_json(&encoded, "example.app", now).unwrap(),
            settings
        );
        assert!(RemoteSettings::decode_json(&encoded, "other.app", now).is_err());
        assert!(RemoteSettings::decode_json(&encoded, "example.app", now - 1).is_err());
        assert!(
            RemoteSettings::decode_json(&encoded, "example.app", settings.expires_at_unix_ms)
                .is_err()
        );

        let mut with_consent = serde_json::to_value(settings).unwrap();
        with_consent["consent"] = json!({"diagnostics":true});
        let with_consent = serde_json::to_vec(&with_consent).unwrap();
        assert!(RemoteSettings::decode_json(&with_consent, "example.app", now).is_err());
        let oversized = vec![b' '; MAX_REMOTE_SETTINGS_BYTES + 1];
        assert!(RemoteSettings::decode_json(&oversized, "example.app", now).is_err());
    }
}
