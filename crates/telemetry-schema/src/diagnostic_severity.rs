use serde::{Deserialize, Serialize};

use super::{ErrorSeverity, Properties, SchemaError};

/// Diagnostic levels below Error. Trace and Debug are local-only.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticSeverity {
    Trace,
    Debug,
    Info,
    Warn,
}

impl DiagnosticSeverity {
    /// Recognizes only lower severity labels accepted on the wire.
    pub fn from_exported_label(label: &str) -> Option<Self> {
        match label {
            "info" => Some(Self::Info),
            "warn" => Some(Self::Warn),
            _ => None,
        }
    }

    pub fn otlp(self) -> Option<(u8, &'static str)> {
        match self {
            Self::Trace | Self::Debug => None,
            Self::Info => Some((9, "INFO")),
            Self::Warn => Some((13, "WARN")),
        }
    }
}

/// Derive OTLP severity from an error event's properties. Missing severity is
/// the legacy Error shape. Callers also validate the typed report's schema.
pub fn diagnostic_otlp_severity(
    properties: &Properties,
) -> Result<(u8, &'static str), SchemaError> {
    let Some(value) = properties.get("severity") else {
        return Ok(ErrorSeverity::Error.otlp());
    };
    if let Some(severity) = value
        .as_str()
        .and_then(DiagnosticSeverity::from_exported_label)
    {
        return severity
            .otlp()
            .ok_or(SchemaError("invalid diagnostic severity"));
    }
    ErrorSeverity::deserialize(value)
        .map(ErrorSeverity::otlp)
        .map_err(|_| SchemaError("invalid diagnostic severity"))
}
