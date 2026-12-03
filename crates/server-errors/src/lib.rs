//! Versioned error identity and deterministic lifecycle transitions.

use std::{error::Error, fmt};
use telemetry_schema::validate_id;
/// SQLite state and transactional notification delivery.
pub mod sqlite;

const FINGERPRINT_V1_DOMAIN: &[u8] = b"telemetry.error.fingerprint\0\x01";

/// Future client clock skew accepted for an error observation, in milliseconds.
pub const MAX_FUTURE_SKEW_MS: u64 = 5 * 60 * 1_000;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Fingerprint([u8; 32]);

impl Fingerprint {
    /// Hash the v1 length-prefixed tuple. The caller verifies any grouping key
    /// against the application's registry before constructing a fingerprint.
    pub fn v1(
        app_id: &str,
        component: &str,
        error_code: &str,
        registered_grouping_key: Option<&str>,
    ) -> Result<Self, DomainError> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(FINGERPRINT_V1_DOMAIN);
        for field in [
            Some(app_id),
            Some(component),
            Some(error_code),
            registered_grouping_key,
        ] {
            if let Some(value) = field {
                validate_id(value).map_err(|_| DomainError::InvalidIdentifier)?;
            }
            // The common validator limits an identifier to 96 ASCII bytes.
            let bytes = field.unwrap_or_default().as_bytes();
            hasher.update(&(bytes.len() as u16).to_be_bytes());
            hasher.update(bytes);
        }
        Ok(Self(*hasher.finalize().as_bytes()))
    }

    /// Reconstruct a fingerprint from an existing stored identifier.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Severity {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
    Critical,
    Fatal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Observation {
    fingerprint: Fingerprint,
    occurred_at_unix_ms: u64,
    received_at_unix_ms: u64,
    severity: Severity,
}

impl Observation {
    /// Preserve historical occurrence times. Cap tolerated future times to
    /// the received time and reject observations beyond the skew budget.
    pub fn new(
        fingerprint: Fingerprint,
        occurred_at_unix_ms: u64,
        received_at_unix_ms: u64,
        severity: Severity,
    ) -> Result<Self, DomainError> {
        if occurred_at_unix_ms.saturating_sub(received_at_unix_ms) > MAX_FUTURE_SKEW_MS {
            return Err(DomainError::FutureTimestamp);
        }
        Ok(Self {
            fingerprint,
            occurred_at_unix_ms: occurred_at_unix_ms.min(received_at_unix_ms),
            received_at_unix_ms,
            severity,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Status {
    New,
    Acknowledged,
    Investigating,
    Resolved,
    Returning,
    Ignored,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    Acknowledge,
    Investigate,
    Resolve,
    Ignore,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Arrival {
    New,
    Repeat,
    Returning,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Change {
    pub arrival: Arrival,
    pub severity_increased: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Summary {
    pub fingerprint: Fingerprint,
    pub status: Status,
    pub status_since_unix_ms: u64,
    pub first_occurred_at_unix_ms: u64,
    pub last_occurred_at_unix_ms: u64,
    pub last_received_at_unix_ms: u64,
    pub count: u64,
    pub highest_severity: Severity,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErrorState(Summary);

impl ErrorState {
    pub fn first(observation: Observation) -> (Self, Change) {
        let state = Self(Summary {
            fingerprint: observation.fingerprint,
            status: Status::New,
            status_since_unix_ms: observation.received_at_unix_ms,
            first_occurred_at_unix_ms: observation.occurred_at_unix_ms,
            last_occurred_at_unix_ms: observation.occurred_at_unix_ms,
            last_received_at_unix_ms: observation.received_at_unix_ms,
            count: 1,
            highest_severity: observation.severity,
        });
        (
            state,
            Change {
                arrival: Arrival::New,
                severity_increased: false,
            },
        )
    }

    pub fn summary(&self) -> &Summary {
        &self.0
    }

    /// The caller processes each observation once. An occurrence at or
    /// before the resolution cutoff updates history without reopening it.
    pub fn observe(&mut self, observation: Observation) -> Result<Change, DomainError> {
        let state = &mut self.0;
        if state.fingerprint != observation.fingerprint {
            return Err(DomainError::FingerprintMismatch);
        }

        let severity_increased = observation.severity > state.highest_severity;
        let arrival = if state.status == Status::Resolved
            && observation.occurred_at_unix_ms > state.status_since_unix_ms
        {
            state.status = Status::Returning;
            state.status_since_unix_ms = observation.received_at_unix_ms;
            Arrival::Returning
        } else {
            Arrival::Repeat
        };
        state.count = state.count.saturating_add(1);
        state.highest_severity = state.highest_severity.max(observation.severity);
        state.first_occurred_at_unix_ms = state
            .first_occurred_at_unix_ms
            .min(observation.occurred_at_unix_ms);
        state.last_occurred_at_unix_ms = state
            .last_occurred_at_unix_ms
            .max(observation.occurred_at_unix_ms);
        state.last_received_at_unix_ms = state
            .last_received_at_unix_ms
            .max(observation.received_at_unix_ms);
        Ok(Change {
            arrival,
            severity_increased,
        })
    }

    /// Apply a deliberate operator transition using server time. Repeating
    /// the active state is a no-op and preserves the original resolution cutoff.
    pub fn apply_action(&mut self, action: Action, at_unix_ms: u64) -> Result<bool, DomainError> {
        let state = &mut self.0;
        let next = match action {
            Action::Acknowledge => Status::Acknowledged,
            Action::Investigate => Status::Investigating,
            Action::Resolve => Status::Resolved,
            Action::Ignore => Status::Ignored,
        };
        if state.status == next {
            return Ok(false);
        }
        if at_unix_ms
            < state
                .last_received_at_unix_ms
                .max(state.status_since_unix_ms)
        {
            return Err(DomainError::StaleAction);
        }
        state.status = next;
        state.status_since_unix_ms = at_unix_ms;
        Ok(true)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DomainError {
    InvalidIdentifier,
    FutureTimestamp,
    FingerprintMismatch,
    StaleAction,
}

impl fmt::Display for DomainError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidIdentifier => "invalid error fingerprint identifier",
            Self::FutureTimestamp => "error occurrence exceeded the clock skew budget",
            Self::FingerprintMismatch => "observation fingerprint does not match error state",
            Self::StaleAction => "action precedes the latest observation or state transition",
        })
    }
}

impl Error for DomainError {}

#[cfg(test)]
mod tests;
