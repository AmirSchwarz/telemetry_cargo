use crate::read_config_file;
use std::collections::BTreeMap;
use std::env;
use telemetry_schema::RemoteSettings;

pub fn load(
    app_ids: &[String],
) -> Result<BTreeMap<String, RemoteSettings>, Box<dyn std::error::Error>> {
    if env::var_os("TELEMETRY_REMOTE_SETTINGS_FILE").is_none() {
        return Ok(BTreeMap::new());
    }
    let body = read_config_file("TELEMETRY_REMOTE_SETTINGS_FILE", 512 * 1024)?;
    let records: Vec<RemoteSettings> = serde_json::from_str(&body)?;
    let mut settings = BTreeMap::new();
    for record in records {
        if !app_ids.contains(&record.app_id) {
            return Err("remote settings refer to an unconfigured app".into());
        }
        // Validate static shape even if the policy expired while the service
        // was offline. The authenticated endpoint checks the actual clock.
        record.validate(&record.app_id, record.expires_at_unix_ms.saturating_sub(1))?;
        if settings.insert(record.app_id.clone(), record).is_some() {
            return Err("multiple remote settings for one app".into());
        }
    }
    Ok(settings)
}
