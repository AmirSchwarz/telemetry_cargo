//! Per-application vocabulary for authenticated network ingestion.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use serde::Deserialize;
use telemetry_schema::{
    error_context,
    log::{is_log_event, LOG_EVENT, LOG_STACK_EVENT},
    stack::STACK_ERROR_EVENT,
    validate_id, Event, PropertyRule, Registry,
};

use crate::{valid_version, Metadata};

const MAX_VALUES: usize = 1024;
const MAX_VERSION_BYTES: usize = 128;

type Values = BTreeSet<String>;
type RegisteredProperties = BTreeMap<String, BTreeMap<String, Values>>;

/// Operator-registered labels. Omitted lists are empty and permit no labels.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IdentifierVocabulary {
    pub releases: Vec<String>,
    pub platforms: Vec<String>,
    pub sdk_versions: Vec<String>,
    pub properties: BTreeMap<String, BTreeMap<String, Vec<String>>>,
    /// Context keys mapped to their exact permitted values on typed errors.
    pub error_context: BTreeMap<String, Vec<String>>,
    /// Metric names without the OTLP `telemetry.` prefix.
    pub metrics: Vec<String>,
    pub spans: Vec<String>,
}

pub struct IdentifierPolicy {
    releases: Values,
    platforms: Values,
    sdk_versions: Values,
    properties: RegisteredProperties,
    error_context: BTreeMap<String, Values>,
    metrics: Values,
    spans: Values,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdentifierPolicyError {
    TooManyValues,
    InvalidValue,
    DuplicateValue,
    UnknownIdentifierProperty,
}

impl fmt::Display for IdentifierPolicyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::TooManyValues => "application vocabulary exceeds its entry limit",
            Self::InvalidValue => "application vocabulary contains an invalid label",
            Self::DuplicateValue => "application vocabulary contains a duplicate label",
            Self::UnknownIdentifierProperty => {
                "application vocabulary contains an unknown identifier property"
            }
        })
    }
}

impl std::error::Error for IdentifierPolicyError {}

impl IdentifierPolicy {
    pub fn new(vocabulary: IdentifierVocabulary) -> Result<Self, IdentifierPolicyError> {
        let mut remaining = MAX_VALUES;
        let releases = collect(
            vocabulary.releases,
            valid_registered_version,
            &mut remaining,
        )?;
        let platforms = collect(vocabulary.platforms, valid_identifier, &mut remaining)?;
        let sdk_versions = collect(
            vocabulary.sdk_versions,
            valid_registered_version,
            &mut remaining,
        )?;
        let metrics = collect(vocabulary.metrics, valid_identifier, &mut remaining)?;
        let spans = collect(vocabulary.spans, valid_identifier, &mut remaining)?;
        let registry = Registry::default();
        let mut properties = BTreeMap::new();
        for (event, configured) in vocabulary.properties {
            if event == STACK_ERROR_EVENT || event == LOG_STACK_EVENT {
                return Err(IdentifierPolicyError::UnknownIdentifierProperty);
            }
            let definition = registry
                .definition(&event)
                .ok_or(IdentifierPolicyError::UnknownIdentifierProperty)?;
            let mut labels = BTreeMap::new();
            for (property, values) in configured {
                if ((event == "error" || event == LOG_EVENT)
                    && matches!(property.as_str(), "context_key" | "context_value"))
                    || definition.properties.get(&property) != Some(&PropertyRule::Identifier)
                {
                    return Err(IdentifierPolicyError::UnknownIdentifierProperty);
                }
                labels.insert(property, collect(values, valid_identifier, &mut remaining)?);
            }
            properties.insert(event, labels);
        }
        let mut error_context = BTreeMap::new();
        for (key, values) in vocabulary.error_context {
            if !valid_identifier(&key) {
                return Err(IdentifierPolicyError::InvalidValue);
            }
            remaining = remaining
                .checked_sub(1)
                .ok_or(IdentifierPolicyError::TooManyValues)?;
            error_context.insert(key, collect(values, valid_identifier, &mut remaining)?);
        }
        Ok(Self {
            releases,
            platforms,
            sdk_versions,
            properties,
            error_context,
            metrics,
            spans,
        })
    }

    pub(crate) fn allows_resource(&self, metadata: &Metadata) -> bool {
        self.releases.contains(&metadata.app_version)
            && self.platforms.contains(&metadata.platform)
            && self.sdk_versions.contains(&metadata.sdk_version)
    }

    pub(crate) fn allows_log(&self, event: &Event, registry: &Registry) -> bool {
        let Some(definition) = registry.definition(&event.event_name) else {
            return false;
        };
        let is_error = matches!(event.event_name.as_str(), "error" | STACK_ERROR_EVENT);
        // A log entry carries the same optional context pair as an error, and
        // the pair is authorized by the same application vocabulary.
        let is_log = is_log_event(&event.event_name);
        let contextual = is_error || is_log;
        if contextual {
            let Ok(context) = error_context(&event.properties) else {
                return false;
            };
            if context.is_some_and(|(key, value)| {
                self.error_context
                    .get(key)
                    .is_none_or(|values| !values.contains(value))
            }) {
                return false;
            }
        }
        let labels = self.properties.get(if is_error {
            "error"
        } else if is_log {
            // Entries with a stack use the same vocabulary as plain ones.
            LOG_EVENT
        } else {
            &event.event_name
        });
        event.properties.iter().all(|(property, value)| {
            if (contextual && matches!(property.as_str(), "context_key" | "context_value"))
                || definition.properties.get(property) != Some(&PropertyRule::Identifier)
            {
                return true;
            }
            let allowed = labels.and_then(|labels| labels.get(property));
            matches!((allowed, value.as_str()), (Some(allowed), Some(value)) if allowed.contains(value))
        })
    }

    pub(crate) fn allows_metric(&self, name: &str) -> bool {
        self.metrics.contains(name)
    }

    pub(crate) fn allows_span(&self, name: &str) -> bool {
        self.spans.contains(name)
    }
}

fn collect(
    entries: Vec<String>,
    valid: impl Fn(&str) -> bool,
    remaining: &mut usize,
) -> Result<Values, IdentifierPolicyError> {
    *remaining = remaining
        .checked_sub(entries.len())
        .ok_or(IdentifierPolicyError::TooManyValues)?;
    let mut values = Values::new();
    for entry in entries {
        if !valid(&entry) {
            return Err(IdentifierPolicyError::InvalidValue);
        }
        if !values.insert(entry) {
            return Err(IdentifierPolicyError::DuplicateValue);
        }
    }
    Ok(values)
}

fn valid_identifier(value: &str) -> bool {
    validate_id(value).is_ok()
}

fn valid_registered_version(value: &str) -> bool {
    value.len() <= MAX_VERSION_BYTES && valid_version(value)
}
