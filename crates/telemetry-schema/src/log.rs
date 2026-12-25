//! The general log event: a structured diagnostic that may carry a short,
//! bounded message written by the application or its user.

use serde::{Deserialize, Serialize};

pub const LOG_EVENT: &str = "log";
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
}
