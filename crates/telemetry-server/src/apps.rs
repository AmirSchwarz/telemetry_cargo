use crate::{auth::TokenHash, read_config_file};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use server_otlp::{IdentifierPolicy, IdentifierVocabulary};
use std::collections::BTreeSet;
use std::env;
use std::num::NonZeroU32;

pub(crate) const MAX_APPS: usize = 1_024;
pub(crate) const MAX_TOKENS_PER_SCOPE: usize = 8;
pub(crate) const MAX_APPLICATION_FILE: usize = 16 * 1024 * 1024;
const MAX_APP_REQUESTS_PER_SECOND: u32 = 200;

pub struct Application {
    pub id: String,
    pub ingestion: Vec<TokenHash>,
    pub analysis: Vec<TokenHash>,
    pub policy: IdentifierPolicy,
    pub requests_per_second: Option<NonZeroU32>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManagedAppConfig {
    pub id: String,
    pub vocabulary: Value,
    pub requests_per_second: Option<NonZeroU32>,
}

impl ManagedAppConfig {
    pub fn into_application(self) -> Result<Application, Box<dyn std::error::Error>> {
        telemetry_schema::validate_id(&self.id)?;
        if matches!(self.id.as_str(), "." | "..") {
            return Err("managed application ID must be an addressable URL segment".into());
        }
        validate_request_rate(self.requests_per_second)?;
        Ok(Application {
            id: self.id,
            ingestion: Vec::new(),
            analysis: Vec::new(),
            policy: IdentifierPolicy::new(serde_json::from_value(self.vocabulary)?)?,
            requests_per_second: self.requests_per_second,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Configuration {
    apps: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    id: String,
    ingestion_hashes: Vec<String>,
    #[serde(default)]
    analysis_hashes: Vec<String>,
    vocabulary: IdentifierVocabulary,
    requests_per_second: Option<NonZeroU32>,
}

pub fn load() -> Result<Vec<Application>, Box<dyn std::error::Error>> {
    let configuration = if env::var_os("TELEMETRY_APPS_FILE").is_some() {
        let json = read_config_file("TELEMETRY_APPS_FILE", MAX_APPLICATION_FILE)?;
        serde_json::from_str::<Configuration>(&json)?
    } else {
        let id = env::var("TELEMETRY_APP_ID")?;
        let hash = read_config_file("TELEMETRY_INGESTION_HASH_FILE", 128)?;
        let vocabulary = read_config_file("TELEMETRY_VOCABULARY_FILE", 256 * 1024)?;
        let analysis = env::var_os("TELEMETRY_ANALYSIS_HASH_FILE")
            .map(|_| read_config_file("TELEMETRY_ANALYSIS_HASH_FILE", 128))
            .transpose()?;
        Configuration {
            apps: vec![Entry {
                id,
                ingestion_hashes: vec![hash.trim().to_owned()],
                analysis_hashes: analysis
                    .into_iter()
                    .map(|hash| hash.trim().to_owned())
                    .collect(),
                vocabulary: serde_json::from_str(&vocabulary)?,
                requests_per_second: None,
            }],
        }
    };
    validate(configuration)
}

fn validate(configuration: Configuration) -> Result<Vec<Application>, Box<dyn std::error::Error>> {
    if !(1..=MAX_APPS).contains(&configuration.apps.len()) {
        return Err(format!("configure between one and {MAX_APPS} applications").into());
    }
    let mut ids = BTreeSet::new();
    let mut hashes = BTreeSet::new();
    configuration
        .apps
        .into_iter()
        .map(|entry| {
            telemetry_schema::validate_id(&entry.id)?;
            if !ids.insert(entry.id.clone()) {
                return Err("application IDs must be unique".into());
            }
            if entry.ingestion_hashes.is_empty() {
                return Err("each application requires an ingestion credential".into());
            }
            validate_request_rate(entry.requests_per_second)?;
            Ok(Application {
                id: entry.id,
                ingestion: scope(entry.ingestion_hashes, &mut hashes)?,
                analysis: scope(entry.analysis_hashes, &mut hashes)?,
                policy: IdentifierPolicy::new(entry.vocabulary)?,
                requests_per_second: entry.requests_per_second,
            })
        })
        .collect()
}

fn validate_request_rate(rate: Option<NonZeroU32>) -> Result<(), &'static str> {
    if rate.is_some_and(|rate| rate.get() > MAX_APP_REQUESTS_PER_SECOND) {
        return Err("application ingestion request rate must be at most 200 per second");
    }
    Ok(())
}

fn scope(
    inputs: Vec<String>,
    seen: &mut BTreeSet<String>,
) -> Result<Vec<TokenHash>, Box<dyn std::error::Error>> {
    if inputs.len() > MAX_TOKENS_PER_SCOPE {
        return Err("too many credentials for an application and role".into());
    }
    inputs
        .into_iter()
        .map(|hash| {
            let token = TokenHash::parse(&hash).ok_or("invalid application credential hash")?;
            if !seen.insert(hash.to_ascii_lowercase()) {
                return Err(
                    "a credential cannot grant access to multiple applications or roles".into(),
                );
            }
            Ok(token)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn entry(id: &str, hash: String) -> serde_json::Value {
        json!({
            "id": id, "ingestion_hashes": [hash], "vocabulary": {
                "releases": ["1.0.0"], "platforms": ["linux"], "sdk_versions": ["0.1.0"]
            }
        })
    }

    #[test]
    fn rejects_credentials_reused_across_apps_and_roles() {
        let first = entry("first.app", "a".repeat(64));
        let config = |apps| serde_json::from_value(json!({"apps": apps})).unwrap();
        assert!(validate(config(vec![
            first.clone(),
            entry("other.app", "A".repeat(64))
        ]))
        .is_err());
        let mut mixed = first.clone();
        mixed["analysis_hashes"] = json!(["a".repeat(64)]);
        assert!(validate(config(vec![mixed])).is_err());
        assert!(validate(config(vec![
            first.clone(),
            entry("other.app", "b".repeat(64))
        ]))
        .is_ok());
        assert!(validate(config(vec![first, entry("first.app", "b".repeat(64))])).is_err());
    }

    #[test]
    fn ingestion_request_rate_is_bounded_per_application() {
        let mut first = entry("first.app", "a".repeat(64));
        first["requests_per_second"] = json!(1);
        let mut other = entry("other.app", "b".repeat(64));
        other["requests_per_second"] = json!(200);
        let entries = validate(
            serde_json::from_value(json!({"apps": [first.clone(), other.clone()]})).unwrap(),
        )
        .unwrap();
        assert_eq!(entries[0].requests_per_second.unwrap().get(), 1);
        assert_eq!(entries[1].requests_per_second.unwrap().get(), 200);
        other["requests_per_second"] = json!(201);
        assert!(
            validate(serde_json::from_value(json!({"apps": [first, other]})).unwrap()).is_err()
        );
    }

    #[test]
    fn configures_a_fleet_and_enforces_its_upper_bound() {
        let config = |count| {
            let apps: Vec<_> = (0..count)
                .map(|index| entry(&format!("fleet.{index}"), format!("{index:064x}")))
                .collect();
            serde_json::from_value(json!({"apps": apps})).unwrap()
        };
        assert_eq!(validate(config(MAX_APPS)).unwrap().len(), MAX_APPS);
        assert!(validate(config(MAX_APPS + 1)).is_err());
    }
}
