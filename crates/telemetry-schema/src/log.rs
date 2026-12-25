//! The general log event: a structured diagnostic that may carry a short,
//! bounded message written by the application or its user.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{validate_id, Properties};

pub const LOG_EVENT: &str = "log";
/// The log event with a sanitized stack trace. It needs extended support consent.
pub const LOG_STACK_EVENT: &str = "log.stack";
/// Prefix of the free-form detail fields on a log entry, such as
/// `info.cursor_position` or `info.system_usage`.
pub const LOG_INFO_PREFIX: &str = "info.";
pub const MAX_LOG_INFO_FIELDS: usize = 16;
pub const LOG_MESSAGE_PROPERTY: &str = "message";
pub const MAX_LOG_MESSAGE_CHARS: usize = 500;
/// Upper bound in UTF-8 bytes for a message of [MAX_LOG_MESSAGE_CHARS].
pub const MAX_LOG_MESSAGE_BYTES: usize = MAX_LOG_MESSAGE_CHARS * 4;

/// Severity levels accepted by the general log event. They match the labels
/// the structured error event exports.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogSeverity {
    Info,
    Warn,
    Error,
    Critical,
    Fatal,
}

/// Trim a message and normalize its line endings. Returns `None` when the
/// result is empty, longer than [MAX_LOG_MESSAGE_CHARS] characters, or
/// contains a control character other than a line feed or tab.
pub fn normalize_log_message(input: &str) -> Option<String> {
    let message = input.trim().replace("\r\n", "\n");
    valid_log_message(&message).then_some(message)
}

/// Whether a message is already in the form [normalize_log_message] produces.
pub fn valid_log_message(message: &str) -> bool {
    !message.is_empty()
        && message.trim() == message
        && message.chars().count() <= MAX_LOG_MESSAGE_CHARS
        && !message
            .chars()
            .any(|character| character.is_control() && !matches!(character, '\n' | '\t'))
}

pub fn is_log_event(name: &str) -> bool {
    matches!(name, LOG_EVENT | LOG_STACK_EVENT)
}

/// Whether a property name is a detail field of a log entry.
pub fn is_info_property(key: &str) -> bool {
    key.strip_prefix(LOG_INFO_PREFIX)
        .is_some_and(|name| !name.is_empty())
}

/// A detail value is a finite number, a boolean, or text that follows the
/// same rules as the log message.
pub fn valid_info_value(value: &Value) -> bool {
    match value {
        Value::Bool(_) => true,
        Value::Number(number) => number.as_f64().is_some_and(f64::is_finite),
        Value::String(text) => valid_log_message(text),
        _ => false,
    }
}

/// Turn caller-supplied detail fields into `info.<name>` properties. Text is
/// normalized like the log message. Returns `None` for an invalid name or
/// value, or for more than [MAX_LOG_INFO_FIELDS] fields.
pub fn info_properties<'a>(
    info: impl IntoIterator<Item = (&'a str, &'a Value)>,
) -> Option<Properties> {
    let mut properties = Properties::new();
    for (name, value) in info {
        let key = format!("{LOG_INFO_PREFIX}{name}");
        if name.is_empty() || validate_id(&key).is_err() {
            return None;
        }
        let value = match value {
            Value::String(text) => Value::String(normalize_log_message(text)?),
            other if valid_info_value(other) => other.clone(),
            _ => return None,
        };
        if properties.insert(key, value).is_some() || properties.len() > MAX_LOG_INFO_FIELDS {
            return None;
        }
    }
    Some(properties)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_are_trimmed_and_bounded() {
        assert_eq!(
            normalize_log_message("  two\r\nlines\t \n").as_deref(),
            Some("two\nlines")
        );
        assert_eq!(normalize_log_message(" \n "), None);
        assert_eq!(normalize_log_message("bell\u{7}"), None);
        assert_eq!(normalize_log_message("lone\rreturn"), None);
        let longest = "ä".repeat(MAX_LOG_MESSAGE_CHARS);
        assert_eq!(longest.len(), MAX_LOG_MESSAGE_BYTES / 2);
        assert_eq!(normalize_log_message(&longest).as_deref(), Some(&*longest));
        assert_eq!(normalize_log_message(&format!("{longest}ä")), None);
        assert!(!valid_log_message(" padded"));
    }

    #[test]
    fn info_fields_are_named_typed_and_bounded() {
        use serde_json::json;
        let position = json!(" 120,340 ");
        let usage = json!(0.42);
        let focused = json!(true);
        let properties = info_properties([
            ("cursor_position", &position),
            ("system_usage", &usage),
            ("focused", &focused),
        ])
        .unwrap();
        assert_eq!(properties["info.cursor_position"], "120,340");
        assert_eq!(properties["info.system_usage"], 0.42);
        assert_eq!(properties["info.focused"], true);
        assert!(is_info_property("info.cursor_position"));
        assert!(!is_info_property("info."));
        assert!(!is_info_property("cursor_position"));

        for invalid in [json!(null), json!([1]), json!({"a": 1}), json!(" ")] {
            assert!(info_properties([("field", &invalid)]).is_none());
        }
        assert!(info_properties([("bad name", &usage)]).is_none());
        assert!(info_properties([("", &usage)]).is_none());
        let names: Vec<String> = (0..=MAX_LOG_INFO_FIELDS).map(|i| format!("f{i}")).collect();
        assert!(info_properties(names.iter().map(|name| (name.as_str(), &usage))).is_none());
        assert!(info_properties(
            names[..MAX_LOG_INFO_FIELDS]
                .iter()
                .map(|name| (name.as_str(), &usage))
        )
        .is_some());
    }
}
