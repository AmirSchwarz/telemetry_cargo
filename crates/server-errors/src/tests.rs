use super::*;

fn fingerprint() -> Fingerprint {
    Fingerprint::v1("example.app", "importer", "import.failed", Some("timeout")).unwrap()
}

fn observed(occurred: u64, received: u64, severity: Severity) -> Observation {
    Observation::new(fingerprint(), occurred, received, severity).unwrap()
}

#[test]
fn pins_v1_fingerprint() {
    assert_eq!(
        blake3::Hash::from_bytes(*fingerprint().as_bytes())
            .to_hex()
            .as_str(),
        "c934dcc390457cfec0f2df21e2fbcb3a9fb5cc327c52aa95fa38cea21be34b28"
    );
}

#[test]
fn fingerprints_are_unambiguous_and_ids_are_validated() {
    assert_ne!(
        Fingerprint::v1("ab", "c", "code", None).unwrap(),
        Fingerprint::v1("a", "bc", "code", None).unwrap()
    );
    assert_ne!(
        Fingerprint::v1("example.app", "importer", "import.failed", None).unwrap(),
        fingerprint()
    );
    for unchecked in ["", "with spaces", "directory/name", "é", "line\nbreak"] {
        assert_eq!(
            Fingerprint::v1("app", "component", "code", Some(unchecked)),
            Err(DomainError::InvalidIdentifier)
        );
    }
    assert_eq!(
        Fingerprint::v1("app", "component", &"x".repeat(97), None),
        Err(DomainError::InvalidIdentifier)
    );
}

#[test]
fn late_occurrences_update_history_without_reopening_resolved_errors() {
    let (mut state, first) = ErrorState::first(observed(100, 120, Severity::Error));
    assert_eq!(first.arrival, Arrival::New);
    assert_eq!(state.summary().status, Status::New);

    assert_eq!(
        state.observe(observed(110, 125, Severity::Warn)).unwrap(),
        Change {
            arrival: Arrival::Repeat,
            severity_increased: false
        }
    );
    assert!(state.apply_action(Action::Acknowledge, 130).unwrap());
    assert_eq!(state.summary().status, Status::Acknowledged);
    assert!(state.apply_action(Action::Investigate, 140).unwrap());
    assert_eq!(state.summary().status, Status::Investigating);
    assert!(state.apply_action(Action::Resolve, 150).unwrap());
    assert!(!state.apply_action(Action::Resolve, 180).unwrap());
    assert_eq!(state.summary().status_since_unix_ms, 150);

    for (occurred, received) in [(90, 190), (149, 191), (150, 192)] {
        assert_eq!(
            state
                .observe(observed(occurred, received, Severity::Error))
                .unwrap()
                .arrival,
            Arrival::Repeat
        );
    }
    assert_eq!(state.summary().status, Status::Resolved);
    assert_eq!(state.summary().first_occurred_at_unix_ms, 90);
    assert_eq!(state.summary().last_occurred_at_unix_ms, 150);
    assert_eq!(
        state.observe(observed(151, 195, Severity::Fatal)).unwrap(),
        Change {
            arrival: Arrival::Returning,
            severity_increased: true
        }
    );
    assert_eq!(state.summary().status, Status::Returning);
    assert_eq!(state.summary().status_since_unix_ms, 195);
    assert_eq!(state.summary().last_received_at_unix_ms, 195);
    assert_eq!(state.summary().count, 6);
    assert_eq!(state.summary().highest_severity, Severity::Fatal);
}

#[test]
fn tolerated_future_times_are_clamped_before_reopen_comparison() {
    let (mut state, _) = ErrorState::first(observed(100, 110, Severity::Error));
    state.apply_action(Action::Resolve, 150).unwrap();
    let future = observed(149 + MAX_FUTURE_SKEW_MS, 149, Severity::Critical);
    assert_eq!(state.observe(future).unwrap().arrival, Arrival::Repeat);
    assert_eq!(state.summary().status, Status::Resolved);
    assert_eq!(state.summary().last_occurred_at_unix_ms, 149);
    assert_eq!(
        Observation::new(
            fingerprint(),
            149 + MAX_FUTURE_SKEW_MS + 1,
            149,
            Severity::Error
        ),
        Err(DomainError::FutureTimestamp)
    );
}

#[test]
fn ignored_errors_stay_ignored_until_operator_action() {
    let (mut state, _) = ErrorState::first(observed(100, 110, Severity::Error));
    state.apply_action(Action::Ignore, 120).unwrap();
    state.observe(observed(130, 140, Severity::Fatal)).unwrap();
    assert_eq!(state.summary().status, Status::Ignored);
    assert_eq!(
        state.apply_action(Action::Investigate, 139),
        Err(DomainError::StaleAction)
    );
    assert!(state.apply_action(Action::Investigate, 145).unwrap());
    assert_eq!(state.summary().status, Status::Investigating);
}

#[test]
fn foreign_observation_cannot_change_existing_state() {
    let (mut state, _) = ErrorState::first(observed(100, 110, Severity::Error));
    let before = state.clone();
    let other = Fingerprint::v1("another.app", "importer", "import.failed", None).unwrap();
    assert_eq!(
        state.observe(Observation::new(other, 120, 130, Severity::Fatal).unwrap()),
        Err(DomainError::FingerprintMismatch)
    );
    assert_eq!(state, before);
}
