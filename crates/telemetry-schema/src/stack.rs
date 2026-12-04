//! Bounded, frame-only stack traces for explicitly opted-in error reports.

use std::fmt::Write;

pub const STACK_ERROR_EVENT: &str = "error.stack";
pub const STACKTRACE_PROPERTY: &str = "stacktrace";
pub const OTLP_STACKTRACE_ATTRIBUTE: &str = "exception.stacktrace";
pub const MAX_STACK_BYTES: usize = 4096;
const MAX_INPUT_BYTES: usize = 64 * 1024;
const MAX_FRAMES: usize = 32;
const MAX_SYMBOL_BYTES: usize = 128;
const MAX_FILE_BYTES: usize = 64;

/// Strip runtime headers, argument text, and directory paths. Recognize Rust
/// backtraces, Dart stacks, and JavaScript stacks with named or anonymous frames.
pub fn sanitize_stack(input: &str) -> Option<String> {
    let mut end = input.len().min(MAX_INPUT_BYTES);
    while !input.is_char_boundary(end) {
        end -= 1;
    }
    let mut lines = input[..end].lines().peekable();
    let mut output = String::new();
    let mut count = 0;
    while let Some(line) = lines.next() {
        let line = line.trim();
        let frame = if let Some(frame) = line.strip_prefix("at ") {
            runtime_frame(frame)
        } else if let Some(frame) = indexed_frame(line, "#", ' ') {
            runtime_frame(frame)
        } else if let Some(symbol) = indexed_frame(line, "", ':') {
            let location = lines
                .next_if(|next| {
                    next.trim()
                        .strip_prefix("at ")
                        .is_some_and(|path| source_location(path).is_some())
                })
                .and_then(|next| source_location(next.trim().strip_prefix("at ")?));
            Some((symbol, location))
        } else if let Some((symbol, location)) = line.split_once('@') {
            source_location(location).map(|location| (symbol, Some(location)))
        } else if let Some((call, _)) = line.rsplit_once('(') {
            // Go's debug.Stack() prints a call with arguments followed by a
            // source line and the instruction offset. Accept only the pair.
            lines
                .next_if(|next| go_source(next).is_some())
                .and_then(|next| {
                    let symbol = call.rsplit('/').next()?.rsplit(").").next()?;
                    Some((symbol, go_source(next)))
                })
        } else {
            None
        };
        let Some((symbol, location)) = frame else {
            continue;
        };
        let symbol = if symbol.is_empty() || !valid_symbol(symbol) {
            if location.is_none() {
                continue;
            }
            "<anonymous>"
        } else {
            symbol
        };
        let mut frame = format!("at {symbol}");
        if let Some(location) = location {
            write!(frame, " ({location})").expect("writing to a String cannot fail");
        }
        let separator = usize::from(!output.is_empty());
        if output.len() + separator + frame.len() > MAX_STACK_BYTES {
            break;
        }
        if separator != 0 {
            output.push('\n');
        }
        output.push_str(&frame);
        count += 1;
        if count == MAX_FRAMES {
            break;
        }
    }
    (!output.is_empty()).then_some(output)
}

/// Validate canonical text without reinterpreting incoming raw exception text.
pub fn validate_stack(stack: &str) -> bool {
    if stack.is_empty() || stack.len() > MAX_STACK_BYTES || stack.ends_with('\n') {
        return false;
    }
    let frames = stack.split('\n');
    frames.clone().count() <= MAX_FRAMES
        && frames.into_iter().all(|line| {
            let Some(frame) = line.strip_prefix("at ") else {
                return false;
            };
            if let Some((symbol, location)) = frame.split_once(" (") {
                valid_symbol(symbol)
                    && location
                        .strip_suffix(')')
                        .is_some_and(|location| source_location(location) == Some(location))
            } else {
                valid_symbol(frame)
            }
        })
}

fn indexed_frame<'a>(line: &'a str, prefix: &str, delimiter: char) -> Option<&'a str> {
    let (index, frame) = line.strip_prefix(prefix)?.split_once(delimiter)?;
    (!index.is_empty() && index.bytes().all(|byte| byte.is_ascii_digit()))
        .then_some(frame.trim_start())
}

fn runtime_frame(frame: &str) -> Option<(&str, Option<&str>)> {
    if let Some((symbol, location)) = frame.split_once(" (") {
        Some((symbol, location.strip_suffix(')').and_then(source_location)))
    } else if let Some((symbol, location)) = frame.rsplit_once('(') {
        source_location(location.strip_suffix(')')?).map(|location| (symbol, Some(location)))
    } else if let Some(location) = source_location(frame) {
        Some(("<anonymous>", Some(location)))
    } else if valid_symbol(frame) {
        Some((frame, None))
    } else {
        None
    }
}

fn go_source(line: &str) -> Option<&str> {
    let path = source_location(line.split_ascii_whitespace().next()?)?;
    path.rsplit_once(':')
        .is_some_and(|(file, _)| file.ends_with(".go"))
        .then_some(path)
}

fn valid_symbol(symbol: &str) -> bool {
    !symbol.is_empty()
        && symbol.len() <= MAX_SYMBOL_BYTES
        && symbol.bytes().any(|byte| byte.is_ascii_alphabetic())
        && !symbol.starts_with("0x")
        && symbol.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'_' | b'.' | b':' | b'$' | b'<' | b'>' | b'{' | b'}' | b'-'
                )
        })
}

fn source_location(path: &str) -> Option<&str> {
    // Drop query and fragment payloads, including attacker-chosen URL content.
    if path.contains(['?', '#', '%', '@']) {
        return None;
    }
    let basename = path.rsplit(['/', '\\']).next()?;
    let name = basename.strip_prefix("package:").unwrap_or(basename);
    let (file_or_line, number) = name.rsplit_once(':')?;
    let number_valid = |number: &str| {
        !number.is_empty()
            && number.bytes().all(|byte| byte.is_ascii_digit())
            && number.parse::<u32>().is_ok()
    };
    if !number_valid(number) {
        return None;
    }
    let file = if let Some((file, line)) = file_or_line.rsplit_once(':') {
        if number_valid(line) {
            file
        } else {
            return None;
        }
    } else {
        file_or_line
    };
    let (_, extension) = file.rsplit_once('.')?;
    if file.len() > MAX_FILE_BYTES
        || !file
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
        || !matches!(
            extension,
            "rs" | "js"
                | "ts"
                | "jsx"
                | "tsx"
                | "mjs"
                | "cjs"
                | "mts"
                | "cts"
                | "dart"
                | "py"
                | "go"
                | "java"
                | "kt"
                | "cs"
                | "swift"
                | "cpp"
                | "c"
                | "cc"
                | "h"
                | "hpp"
                | "m"
                | "mm"
                | "rb"
                | "php"
        )
    {
        return None;
    }
    Some(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_only_frames_and_removes_paths_and_argument_payloads() {
        let raw =
            "Error: secret-message\n  at importDocument (/home/alice/private/import.js:12:8)\n\
                   at run(user-secret)\n#0      Parser.read (package:app/src/parser.dart:28:3)\n\
                     1: import::task\n        at C:\\Users\\alice\\code\\import.rs:42:9\n\
                   frame@https://user:password@example.invalid/main.js:5:4\n\
                   at Source (https://example.invalid/x.js?secret:1:2)";
        let cleaned = sanitize_stack(raw).unwrap();
        assert_eq!(
            cleaned,
            "at importDocument (import.js:12:8)\nat Parser.read (parser.dart:28:3)\nat import::task (import.rs:42:9)\nat Source"
        );
        assert!(validate_stack(&cleaned));
        assert_eq!(sanitize_stack(&cleaned).as_deref(), Some(cleaned.as_str()));
        assert!(!validate_stack(raw));
        assert!(!validate_stack("at a (/root/main.rs:1)"));
        assert!(!validate_stack("at a(main.rs:1)"));
        assert!(!validate_stack("at a\r\n"));
        assert!(sanitize_stack("a first-line exception").is_none());
    }

    #[test]
    fn captures_go_and_jvm_frames_without_arguments_or_instruction_offsets() {
        let stack = "goroutine 1 [running]:\nmain.(*Worker).read(0x123, \"private\")\n\
                     /home/alice/private/loader.go:23 +0x1d\n\
                     at example.Parser.load(Parser.kt:42)";
        assert_eq!(
            sanitize_stack(stack).as_deref(),
            Some("at read (loader.go:23)\nat example.Parser.load (Parser.kt:42)")
        );
    }

    #[test]
    fn limits_stack_to_32_frames_and_4k() {
        let trace = "at foo\n".repeat(90);
        let cleaned = sanitize_stack(&trace).unwrap();
        assert_eq!(cleaned.lines().count(), 32);
        assert!(validate_stack(&cleaned));
        assert!(!validate_stack(trace.trim_end()));

        let frame = format!(
            "at {} ({}:19:20)\n",
            "a".repeat(128),
            "b".repeat(60) + ".rs"
        );
        let cleaned = sanitize_stack(&frame.repeat(60)).unwrap();
        assert!(cleaned.len() <= MAX_STACK_BYTES);
        assert!(cleaned.lines().count() < 32);
        assert!(validate_stack(&cleaned));
    }
}
