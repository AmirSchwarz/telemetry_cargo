use super::*;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

const APP: &str = "example.app";

fn fingerprint(app: &str, code: &str) -> Fingerprint {
    Fingerprint::v1(app, "component", code, None).unwrap()
}

fn observation(
    group: Fingerprint,
    occurred: u64,
    received: u64,
    severity: Severity,
) -> Observation {
    Observation::new(group, occurred, received, severity).unwrap()
}

fn init(connection: &mut Connection) {
    let tx = connection.transaction().unwrap();
    install(&tx).unwrap();
    tx.commit().unwrap();
}

fn write(
    connection: &mut Connection,
    app: &str,
    sequence: i64,
    observation: Observation,
) -> ApplyOutcome {
    let tx = connection.transaction().unwrap();
    let result = apply_observation(&tx, app, sequence, observation).unwrap();
    tx.commit().unwrap();
    result
}

fn claim(connection: &mut Connection, now: u64, duration: u64) -> Option<Notification> {
    let tx = connection.transaction().unwrap();
    let claimed = claim_notification(&tx, now, duration).unwrap();
    tx.commit().unwrap();
    claimed
}

#[test]
fn state_marker_and_outbox_follow_the_callers_transaction() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    connection
        .execute(
            "CREATE TABLE journal_marker (sequence INTEGER PRIMARY KEY)",
            [],
        )
        .unwrap();
    let group = fingerprint(APP, "failed");
    let observation = observation(group, 100, 110, Severity::Error);
    let tx = connection.transaction().unwrap();
    apply_observation(&tx, APP, 1, observation).unwrap();
    tx.execute("INSERT INTO journal_marker VALUES (1)", [])
        .unwrap();
    tx.rollback().unwrap();
    assert!(summary(&connection, APP, group).unwrap().is_none());
    assert!(claim(&mut connection, 110, 30).is_none());
    let markers: u64 = connection
        .query_row("SELECT COUNT(*) FROM journal_marker", [], |row| row.get(0))
        .unwrap();
    assert_eq!(markers, 0);

    let tx = connection.transaction().unwrap();
    tx.execute("INSERT INTO journal_marker VALUES (1)", [])
        .unwrap();
    assert_eq!(
        apply_observation(&tx, APP, 1, observation).unwrap(),
        ApplyOutcome::Applied(Change {
            arrival: Arrival::New,
            severity_increased: false
        }),
    );
    tx.commit().unwrap();
    assert_eq!(
        write(&mut connection, APP, 1, observation),
        ApplyOutcome::Duplicate
    );
    assert_eq!(summary(&connection, APP, group).unwrap().unwrap().count, 1);

    let tx = connection.transaction().unwrap();
    assert!(matches!(
        apply_observation(&tx, "foreign.app", 1, observation),
        Err(StoreError::ReplayConflict)
    ));
    tx.rollback().unwrap();
    let notification = claim(&mut connection, 110, 30).unwrap();
    assert_eq!(notification.rule(), NotificationRule::New);
    assert_eq!(notification.app_id(), APP);
    assert_eq!(notification.fingerprint(), group);
    assert_eq!(notification.severity(), Severity::Error);
    assert_eq!(notification.occurred_at_unix_ms(), 100);
    assert!(claim(&mut connection, 110, 30).is_none());
}

#[test]
fn app_scoped_list_and_actions_respect_the_cursor_and_history() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    for (app, sequence, code) in [
        (APP, 1, "failed"),
        (APP, 2, "other"),
        ("foreign.app", 3, "failed"),
    ] {
        write(
            &mut connection,
            app,
            sequence,
            observation(fingerprint(app, code), 100, 110, Severity::Error),
        );
    }
    let first = list_summaries(&connection, APP, None, 1).unwrap();
    assert_eq!(first.len(), 1);
    let second = list_summaries(&connection, APP, Some(first[0].fingerprint), 200).unwrap();
    assert_eq!(second.len(), 1);
    assert_ne!(first[0].fingerprint, second[0].fingerprint);
    assert!(
        summary(&connection, APP, fingerprint("foreign.app", "failed"))
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        list_summaries(&connection, APP, None, 201),
        Err(StoreError::InvalidListLimit)
    ));

    let tx = connection.transaction().unwrap();
    let target = second[0].fingerprint;
    assert_eq!(
        apply_action(&tx, "foreign.app", target, Action::Resolve, 120).unwrap(),
        None
    );
    assert_eq!(
        apply_action(&tx, APP, target, Action::Resolve, 120).unwrap(),
        Some(true)
    );
    assert_eq!(
        apply_action(&tx, APP, target, Action::Resolve, 125).unwrap(),
        Some(false)
    );
    tx.commit().unwrap();
    let audit: (String, String, u64) = connection
        .query_row(
            "SELECT from_status, to_status, at FROM error_actions",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(audit, ("new".into(), "resolved".into(), 120));
}

#[test]
fn outbox_rules_are_deterministic_and_ignored_observations_are_muted() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    let group = fingerprint(APP, "failed");
    write(
        &mut connection,
        APP,
        1,
        observation(group, 100, 110, Severity::Error),
    );
    let tx = connection.transaction().unwrap();
    apply_action(&tx, APP, group, Action::Resolve, 120).unwrap();
    tx.commit().unwrap();

    let late = write(
        &mut connection,
        APP,
        2,
        observation(group, 120, 130, Severity::Warn),
    );
    assert!(matches!(
        late,
        ApplyOutcome::Applied(Change {
            arrival: Arrival::Repeat,
            ..
        })
    ));
    assert_eq!(
        write(
            &mut connection,
            APP,
            3,
            observation(group, 121, 131, Severity::Fatal)
        ),
        ApplyOutcome::Applied(Change {
            arrival: Arrival::Returning,
            severity_increased: true
        }),
    );

    let tx = connection.transaction().unwrap();
    apply_action(&tx, APP, group, Action::Ignore, 135).unwrap();
    tx.commit().unwrap();
    write(
        &mut connection,
        APP,
        4,
        observation(group, 140, 150, Severity::Fatal),
    );
    let rules: Vec<(i64, String)> = connection
        .prepare("SELECT journal_sequence, rule FROM error_notifications ORDER BY id")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rules,
        [
            (1, "new".into()),
            (3, "returning".into()),
            (3, "severity_escalation".into()),
            (3, "fatal".into()),
        ]
    );
    assert_eq!(summary(&connection, APP, group).unwrap().unwrap().count, 4);
}

struct TempDb(PathBuf);

impl TempDb {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("telemetry-errors-{}-{nonce}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn open(&self) -> Connection {
        Connection::open(self.0.join("errors.sqlite")).unwrap()
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn leased_retry_survives_reopen_and_rejects_stale_completions() {
    let path = TempDb::new();
    let mut first = path.open();
    init(&mut first);
    let group = fingerprint(APP, "failed");
    write(
        &mut first,
        APP,
        4,
        observation(group, 100, 110, Severity::Error),
    );
    let original = claim(&mut first, 110, 50).unwrap();
    assert_eq!(original.attempt(), 1);

    let mut second = path.open();
    assert!(claim(&mut second, 159, 50).is_none());
    let expired = claim(&mut second, 160, 50).unwrap();
    assert_eq!(expired.attempt(), 2);
    assert_eq!(original.idempotency_key(), expired.idempotency_key());
    let tx = second.transaction().unwrap();
    assert!(!complete_notification(&tx, &original, 161).unwrap());
    assert!(retry_notification(&tx, &expired, 161, 2_500).unwrap());
    tx.commit().unwrap();
    drop(first);
    drop(second);

    let mut reopened = path.open();
    assert!(claim(&mut reopened, 2_660, 50).is_none());
    let retry = claim(&mut reopened, 2_661, 50).unwrap();
    assert_eq!(retry.attempt(), 3);
    assert_eq!(retry.idempotency_key(), original.idempotency_key());
    let tx = reopened.transaction().unwrap();
    assert!(complete_notification(&tx, &retry, 2_662).unwrap());
    assert!(!complete_notification(&tx, &retry, 2_662).unwrap());
    tx.commit().unwrap();
    assert!(claim(&mut reopened, 3_000, 50).is_none());
}

#[test]
fn permanent_failure_is_terminal_and_retry_hint_cannot_lower_backoff() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    let group = fingerprint(APP, "failed");
    write(
        &mut connection,
        APP,
        1,
        observation(group, 100, 110, Severity::Error),
    );
    let original = claim(&mut connection, 110, 50).unwrap();
    let tx = connection.transaction().unwrap();
    assert!(retry_notification(&tx, &original, 111, 1).unwrap());
    tx.commit().unwrap();

    assert!(claim(&mut connection, 1_110, 50).is_none());
    let retry = claim(&mut connection, 1_111, 50).unwrap();
    let tx = connection.transaction().unwrap();
    assert!(!fail_notification(&tx, &original, 1_112).unwrap());
    assert!(fail_notification(&tx, &retry, 1_112).unwrap());
    assert!(!complete_notification(&tx, &retry, 1_112).unwrap());
    tx.commit().unwrap();
    assert!(claim(&mut connection, 3_000, 50).is_none());
    let receipt: (Option<u64>, Option<u64>) = connection
        .query_row(
            "SELECT delivered_at, failed_at FROM error_notifications",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(receipt, (None, Some(1_112)));
}

#[test]
fn expiry_is_bounded_and_preserves_pending_notifications_app_scope_and_cutoff() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);

    let oldest = fingerprint(APP, "oldest");
    let retrying = fingerprint(APP, "retrying");
    let newer = fingerprint(APP, "newer");
    let boundary = fingerprint(APP, "boundary");
    let foreign = fingerprint("foreign.app", "foreign");
    for (app, group, seq, received) in [
        (APP, oldest, 1, 100),
        (APP, retrying, 2, 101),
        (APP, newer, 3, 102),
        ("foreign.app", foreign, 4, 103),
        (APP, boundary, 5, 110),
    ] {
        write(
            &mut connection,
            app,
            seq,
            observation(group, 1, received, Severity::Error),
        );
    }
    let old_notice = claim(&mut connection, 110, 50).unwrap();
    let pending = claim(&mut connection, 110, 50).unwrap();
    let new_notice = claim(&mut connection, 110, 50).unwrap();
    let foreign_notice = claim(&mut connection, 110, 50).unwrap();
    let boundary_notice = claim(&mut connection, 110, 50).unwrap();
    let tx = connection.transaction().unwrap();
    assert!(complete_notification(&tx, &old_notice, 111).unwrap());
    assert!(retry_notification(&tx, &pending, 111, 1_000).unwrap());
    assert!(fail_notification(&tx, &new_notice, 111).unwrap());
    assert!(complete_notification(&tx, &foreign_notice, 111).unwrap());
    assert!(complete_notification(&tx, &boundary_notice, 111).unwrap());
    assert_eq!(
        apply_action(&tx, APP, oldest, Action::Resolve, 111).unwrap(),
        Some(true)
    );
    assert_eq!(
        apply_action(&tx, APP, newer, Action::Acknowledge, 112).unwrap(),
        Some(true)
    );
    tx.commit().unwrap();

    let tx = connection.transaction().unwrap();
    assert!(matches!(
        prune_expired_errors(&tx, APP, 110, 0),
        Err(StoreError::InvalidPruneLimit)
    ));
    assert_eq!(prune_expired_errors(&tx, APP, 110, 1).unwrap(), 1);
    assert!(summary(&tx, APP, oldest).unwrap().is_none());
    assert!(summary(&tx, APP, newer).unwrap().is_some());
    tx.rollback().unwrap();
    assert!(summary(&connection, APP, oldest).unwrap().is_some());

    let tx = connection.transaction().unwrap();
    assert_eq!(prune_expired_errors(&tx, APP, 110, 200).unwrap(), 2);
    tx.commit().unwrap();

    assert!(summary(&connection, APP, oldest).unwrap().is_none());
    assert!(summary(&connection, APP, newer).unwrap().is_none());
    assert!(summary(&connection, APP, retrying).unwrap().is_some());
    assert!(summary(&connection, APP, boundary).unwrap().is_some());
    assert!(summary(&connection, "foreign.app", foreign)
        .unwrap()
        .is_some());
    let action_count: u64 = connection
        .query_row("SELECT COUNT(*) FROM error_actions", [], |row| row.get(0))
        .unwrap();
    let notice_count: u64 = connection
        .query_row("SELECT COUNT(*) FROM error_notifications", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(action_count, 0);
    assert_eq!(notice_count, 3);
    assert_eq!(
        claim(&mut connection, 1_111, 50).unwrap().fingerprint(),
        retrying
    );

    assert_eq!(
        write(
            &mut connection,
            APP,
            1,
            observation(oldest, 1, 100, Severity::Error)
        ),
        ApplyOutcome::Duplicate,
    );
    assert!(summary(&connection, APP, oldest).unwrap().is_none());
    assert_eq!(
        write(
            &mut connection,
            APP,
            6,
            observation(oldest, 1, 200, Severity::Error)
        ),
        ApplyOutcome::Applied(Change {
            arrival: Arrival::New,
            severity_increased: false
        }),
    );
}

#[test]
fn list_notifications_paginates_one_apps_durable_delivery_receipts() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);

    let sent = fingerprint(APP, "sent");
    let other = fingerprint("foreign.app", "other");
    let failed = fingerprint(APP, "failed");
    let retrying = fingerprint(APP, "retrying");
    let pending = fingerprint(APP, "pending");
    for (app, group, seq, received) in [
        (APP, sent, 1, 10),
        ("foreign.app", other, 2, 20),
        (APP, failed, 3, 11),
        (APP, retrying, 4, 12),
        (APP, pending, 5, 20),
    ] {
        write(
            &mut connection,
            app,
            seq,
            observation(group, received - 1, received, Severity::Error),
        );
    }
    let sent_claim = claim(&mut connection, 12, 50).unwrap();
    let failed_claim = claim(&mut connection, 12, 50).unwrap();
    let retry_claim = claim(&mut connection, 12, 50).unwrap();
    let tx = connection.transaction().unwrap();
    assert!(complete_notification(&tx, &sent_claim, 13).unwrap());
    assert!(fail_notification(&tx, &failed_claim, 14).unwrap());
    assert!(retry_notification(&tx, &retry_claim, 15, 2_500).unwrap());
    tx.commit().unwrap();

    let page = list_notifications(&connection, APP, 0, 2).unwrap();
    assert_eq!(
        page,
        [
            NotificationReceipt {
                id: 1,
                fingerprint: sent,
                rule: NotificationRule::New,
                status: NotificationStatus::Sent,
                observed_at_unix_ms: 9,
                attempts: 1,
                terminal_at_unix_ms: Some(13),
                grouped_into: None,
                grouped_count: 0,
            },
            NotificationReceipt {
                id: 3,
                fingerprint: failed,
                rule: NotificationRule::New,
                status: NotificationStatus::Failed,
                observed_at_unix_ms: 10,
                attempts: 1,
                terminal_at_unix_ms: Some(14),
                grouped_into: None,
                grouped_count: 0,
            },
        ]
    );
    let next = list_notifications(&connection, APP, page[1].id, 2).unwrap();
    assert_eq!(
        next,
        [
            NotificationReceipt {
                id: 4,
                fingerprint: retrying,
                rule: NotificationRule::New,
                status: NotificationStatus::Retrying,
                observed_at_unix_ms: 11,
                attempts: 1,
                terminal_at_unix_ms: None,
                grouped_into: None,
                grouped_count: 0,
            },
            NotificationReceipt {
                id: 5,
                fingerprint: pending,
                rule: NotificationRule::New,
                status: NotificationStatus::Pending,
                observed_at_unix_ms: 19,
                attempts: 0,
                terminal_at_unix_ms: None,
                grouped_into: None,
                grouped_count: 0,
            },
        ]
    );
    assert!(list_notifications(&connection, APP, next[1].id, 2)
        .unwrap()
        .is_empty());
    let foreign = list_notifications(&connection, "foreign.app", 0, 200).unwrap();
    assert_eq!(foreign.len(), 1);
    assert_eq!(foreign[0].fingerprint, other);
    assert!(matches!(
        list_notifications(&connection, APP, -1, 1),
        Err(StoreError::InvalidNotificationCursor),
    ));
    assert!(matches!(
        list_notifications(&connection, APP, 0, 201),
        Err(StoreError::InvalidListLimit),
    ));
}

#[test]
fn receipt_id_migration_and_expiry_preserve_existing_pagination_cursors() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    let group = fingerprint(APP, "first");
    write(
        &mut connection,
        APP,
        1,
        observation(group, 1, 10, Severity::Error),
    );
    let before_upgrade = list_notifications(&connection, APP, 0, 1).unwrap()[0].id;

    // Simulate deployment from the existing receipt schema without the new
    // sequence table.
    connection
        .execute("DROP TABLE error_notification_sequence", [])
        .unwrap();
    init(&mut connection);
    let second = fingerprint(APP, "second");
    write(
        &mut connection,
        APP,
        2,
        observation(second, 2, 11, Severity::Error),
    );
    let newest = list_notifications(&connection, APP, before_upgrade, 1).unwrap()[0].id;
    assert!(newest > before_upgrade);

    let first_notice = claim(&mut connection, 12, 50).unwrap();
    let second_notice = claim(&mut connection, 12, 50).unwrap();
    let tx = connection.transaction().unwrap();
    assert!(complete_notification(&tx, &first_notice, 13).unwrap());
    assert!(complete_notification(&tx, &second_notice, 13).unwrap());
    assert_eq!(prune_expired_errors(&tx, APP, 20, 200).unwrap(), 2);
    tx.commit().unwrap();
    assert!(list_notifications(&connection, APP, 0, 1)
        .unwrap()
        .is_empty());

    init(&mut connection);
    write(
        &mut connection,
        APP,
        3,
        observation(group, 1, 30, Severity::Error),
    );
    let next = list_notifications(&connection, APP, newest, 1).unwrap();
    assert_eq!(next.len(), 1);
    assert!(next[0].id > newest);
}

#[test]
fn notification_expiry_unblocks_group_pruning_without_canceling_live_leases() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);

    let active = fingerprint(APP, "active");
    let retrying = fingerprint(APP, "retrying");
    let idle = fingerprint(APP, "idle");
    let boundary = fingerprint(APP, "boundary");
    let foreign = fingerprint("foreign.app", "foreign");
    for (app, group, seq, received) in [
        (APP, active, 1, 10),
        (APP, retrying, 2, 11),
        (APP, idle, 3, 12),
        ("foreign.app", foreign, 4, 13),
        (APP, boundary, 5, 20),
    ] {
        write(
            &mut connection,
            app,
            seq,
            observation(group, 1, received, Severity::Error),
        );
    }
    let active_claim = claim(&mut connection, 11, 100).unwrap();
    let future_retry = claim(&mut connection, 11, 100).unwrap();
    let tx = connection.transaction().unwrap();
    assert!(retry_notification(&tx, &future_retry, 12, 10_000).unwrap());
    assert_eq!(prune_expired_errors(&tx, APP, 20, 200).unwrap(), 0);

    assert_eq!(expire_notifications(&tx, APP, 20, 50, 1).unwrap(), 1);
    let receipts = list_notifications(&tx, APP, 0, 200).unwrap();
    assert_eq!(receipts[0].status, NotificationStatus::Retrying);
    assert_eq!(receipts[1].status, NotificationStatus::Failed);
    assert_eq!(receipts[1].terminal_at_unix_ms, Some(50));
    assert_eq!(receipts[2].status, NotificationStatus::Pending);
    assert_eq!(expire_notifications(&tx, APP, 20, 50, 200).unwrap(), 1);
    assert_eq!(prune_expired_errors(&tx, APP, 20, 200).unwrap(), 2);
    assert!(summary(&tx, APP, idle).unwrap().is_none());
    assert!(summary(&tx, APP, retrying).unwrap().is_none());
    assert!(summary(&tx, APP, active).unwrap().is_some());
    assert!(summary(&tx, APP, boundary).unwrap().is_some());
    assert!(summary(&tx, "foreign.app", foreign).unwrap().is_some());

    assert_eq!(expire_notifications(&tx, APP, 20, 110, 200).unwrap(), 0);
    assert_eq!(expire_notifications(&tx, APP, 20, 111, 200).unwrap(), 1);
    assert!(!complete_notification(&tx, &active_claim, 111).unwrap());
    assert_eq!(prune_expired_errors(&tx, APP, 20, 200).unwrap(), 1);
    tx.commit().unwrap();
}

fn write_details(
    connection: &mut Connection,
    sequence: i64,
    observation: Observation,
    dimensions: Option<ErrorDimensions<'_>>,
    policy: Option<BurstPolicy>,
) -> ApplyOutcome {
    let tx = connection.transaction().unwrap();
    let result =
        apply_observation_with_details(&tx, APP, sequence, observation, dimensions, policy)
            .unwrap();
    tx.commit().unwrap();
    result
}

#[test]
fn dimensions_are_app_scoped_bounded_and_idempotent() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);

    let group = fingerprint(APP, "failed");
    for index in 0..34 {
        let version = format!("1.0.{index}+test");
        let labels = ErrorDimensions {
            release: &version,
            platform: "linux",
        };
        write_details(
            &mut connection,
            index + 1,
            observation(group, 1, 100 + index as u64, Severity::Error),
            Some(labels),
            None,
        );
    }
    let first_labels = ErrorDimensions {
        release: "1.0.0+test",
        platform: "linux",
    };
    let second_first = observation(group, 1, 99, Severity::Error);
    write_details(&mut connection, 35, second_first, Some(first_labels), None);
    assert_eq!(
        write_details(&mut connection, 35, second_first, Some(first_labels), None),
        ApplyOutcome::Duplicate,
    );
    let same_release_other_platform = ErrorDimensions {
        release: first_labels.release,
        platform: "macos",
    };
    write_details(
        &mut connection,
        36,
        observation(group, 1, 140, Severity::Error),
        Some(same_release_other_platform),
        None,
    );

    let dimensions = list_dimensions(&connection, APP, group).unwrap();
    assert_eq!(dimensions.len(), 32);
    assert_eq!(
        dimensions[0],
        ErrorDimensionCount {
            release: first_labels.release.into(),
            platform: first_labels.platform.into(),
            occurrences: 2,
            first_received_unix_ms: 99,
            last_received_unix_ms: 100,
        }
    );
    assert!(list_dimensions(&connection, "foreign.app", group)
        .unwrap()
        .is_empty());
    assert_eq!(summary(&connection, APP, group).unwrap().unwrap().count, 36);
    assert!(!dimensions.iter().any(|entry| entry.platform == "macos"));
    assert!(!dimensions
        .iter()
        .any(|entry| entry.release == "1.0.32+test"));

    let tx = connection.transaction().unwrap();
    assert_eq!(expire_notifications(&tx, APP, 150, 200, 200).unwrap(), 1);
    assert_eq!(prune_expired_errors(&tx, APP, 150, 200).unwrap(), 1);
    assert!(list_dimensions(&tx, APP, group).unwrap().is_empty());
    tx.commit().unwrap();
}

#[test]
fn burst_alerts_emit_once_per_received_time_window_across_replays_and_rollover() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    let group = fingerprint(APP, "failed");
    let policy = BurstPolicy::new(1_000, 2).unwrap();

    for (sequence, received, policy) in [
        (1, 900, Some(policy)),
        (2, 1_000, Some(policy)),
        (3, 999, Some(policy)), // previous window still eligible
        (4, 998, Some(policy)), // previous window already alerted
        (5, 1_001, Some(policy)),
        (6, 3_000, Some(policy)),
        (7, 997, Some(policy)), // older window had expired
        (8, 3_001, None),       // optional policy disabled for this observation
        (9, 3_002, Some(policy)),
    ] {
        let observed = observation(group, received - 1, received, Severity::Error);
        write_details(&mut connection, sequence, observed, None, policy);
        assert_eq!(
            write_details(&mut connection, sequence, observed, None, policy),
            ApplyOutcome::Duplicate,
        );
    }
    let bursts: Vec<_> = list_notifications(&connection, APP, 0, 200)
        .unwrap()
        .into_iter()
        .filter(|notification| notification.rule == NotificationRule::CountBurst)
        .map(|notification| notification.observed_at_unix_ms)
        .collect();
    assert_eq!(bursts, [998, 1_000, 3_001]);
    assert!(matches!(
        BurstPolicy::new(999, 2),
        Err(StoreError::InvalidBurstPolicy)
    ));
    assert!(matches!(
        BurstPolicy::new(1_000, 1),
        Err(StoreError::InvalidBurstPolicy)
    ));

    let changed = BurstPolicy::new(1_000, 3).unwrap();
    write_details(
        &mut connection,
        10,
        observation(group, 3_001, 3_010, Severity::Error),
        None,
        Some(changed),
    );
    assert_eq!(
        list_notifications(&connection, APP, 0, 200).unwrap().len(),
        4
    );
    let tx = connection.transaction().unwrap();
    assert_eq!(
        expire_notifications(&tx, APP, 4_000, 5_000, 200).unwrap(),
        4
    );
    assert_eq!(prune_expired_errors(&tx, APP, 4_000, 200).unwrap(), 1);
    let windows: usize = tx
        .query_row("SELECT COUNT(*) FROM error_burst_windows", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(windows, 0);
    tx.commit().unwrap();
}

#[test]
fn old_outbox_rule_constraint_migrates_without_recreating_receipts() {
    let mut connection = Connection::open_in_memory().unwrap();
    let original = include_str!("outbox-schema.sql").replace(", 'count_burst'", "");
    connection.execute_batch(&original).unwrap();
    connection
        .execute_batch(
            "CREATE INDEX error_notifications_app_id ON error_notifications (app_id, id);",
        )
        .unwrap();
    let group = fingerprint(APP, "failed");
    connection
        .execute(
            "INSERT INTO error_notifications
                (id, journal_sequence, app_id, fingerprint, rule, occurred_at, severity, ready_at,
                 attempts, delivered_at)
             VALUES (9, 9, ?1, ?2, 'new', 100, 4, 101, 1, 105)",
            params![APP, group.as_bytes()],
        )
        .unwrap();
    init(&mut connection);
    init(&mut connection);
    let old = list_notifications(&connection, APP, 0, 200).unwrap();
    assert_eq!(old.len(), 1);
    assert_eq!(old[0].id, 9);
    assert_eq!(old[0].status, NotificationStatus::Sent);
    assert_eq!(old[0].terminal_at_unix_ms, Some(105));

    let policy = BurstPolicy::new(1_000, 2).unwrap();
    write_details(
        &mut connection,
        10,
        observation(group, 100, 110, Severity::Error),
        None,
        Some(policy),
    );
    write_details(
        &mut connection,
        11,
        observation(group, 101, 111, Severity::Error),
        None,
        Some(policy),
    );
    let upgraded = list_notifications(&connection, APP, 9, 200).unwrap();
    assert_eq!(upgraded.len(), 2);
    assert_eq!(upgraded[1].id, 11);
    assert_eq!(upgraded[1].rule, NotificationRule::CountBurst);
}

fn action<'a>(
    action: &'a str,
    platform: &'a str,
    release: &'a str,
    result: ActionOutcome,
) -> ActionObservation<'a> {
    ActionObservation {
        action,
        platform,
        release,
        result,
    }
}

#[test]
fn failure_rate_uses_completed_action_attempts_and_alerts_once_per_window() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);

    let policy = FailureRatePolicy::new("upload", 1_000, 2, 6_000).unwrap();
    let tx = connection.transaction().unwrap();
    for (sequence, received, action_id, outcome) in [
        (1, 100, "upload", ActionOutcome::Failure),
        (2, 110, "upload", ActionOutcome::Cancelled),
        (3, 120, "unrelated", ActionOutcome::Failure),
        (4, 130, "upload", ActionOutcome::Success),
    ] {
        observe_action(
            &tx,
            APP,
            sequence,
            received,
            action(action_id, "linux", "v1", outcome),
            Some(&policy),
            None,
        )
        .unwrap();
        assert!(list_notifications(&tx, APP, 0, 100).unwrap().is_empty());
    }
    for (sequence, received) in [(5, 140), (6, 150), (7, 1_000), (8, 1_001)] {
        let failed = action("upload", "linux", "v1", ActionOutcome::Failure);
        observe_action(&tx, APP, sequence, received, failed, Some(&policy), None).unwrap();
    }
    let receipts = list_notifications(&tx, APP, 0, 100).unwrap();
    assert_eq!(receipts.len(), 2);
    assert_eq!(receipts[0].rule, NotificationRule::FailureRate);
    assert_eq!(receipts[0].observed_at_unix_ms, 140);
    assert_eq!(receipts[1].observed_at_unix_ms, 1_001);
    assert_eq!(receipts[0].fingerprint, receipts[1].fingerprint);
    assert!(list_notifications(&tx, "foreign.app", 0, 100)
        .unwrap()
        .is_empty());
    tx.commit().unwrap();

    let active = claim(&mut connection, 1_002, 50).unwrap();
    let tx = connection.transaction().unwrap();
    assert_eq!(
        expire_notifications(&tx, APP, 2_000, 1_003, 200).unwrap(),
        1
    );
    let list = list_notifications(&tx, APP, 0, 100).unwrap();
    assert_eq!(list[1].status, NotificationStatus::Failed);
    assert_eq!(list[1].terminal_at_unix_ms, Some(1_003));
    assert_eq!(prune_expired_errors(&tx, APP, 2_000, 200).unwrap(), 0);
    assert_eq!(list_notifications(&tx, APP, 0, 100).unwrap().len(), 1);
    assert!(complete_notification(&tx, &active, 1_004).unwrap());
    assert_eq!(prune_expired_errors(&tx, APP, 2_000, 200).unwrap(), 0);
    assert!(list_notifications(&tx, APP, 0, 100).unwrap().is_empty());
    tx.commit().unwrap();
}

#[test]
fn regression_compares_two_release_denominators_in_same_app_and_platform_window() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    let policy =
        ReleaseRegressionPolicy::new("upload", "linux", "v1", "v2", 1_000, 4, 2_500).unwrap();
    let tx = connection.transaction().unwrap();
    for sequence in 1..=4 {
        observe_action(
            &tx,
            APP,
            sequence,
            900,
            action("upload", "linux", "v1", ActionOutcome::Success),
            None,
            Some(&policy),
        )
        .unwrap();
    }
    for (offset, candidate) in [
        action("upload", "linux", "v2", ActionOutcome::Failure),
        action("upload", "linux", "v2", ActionOutcome::Success),
        action("upload", "linux", "v2", ActionOutcome::Failure),
        action("upload", "linux", "v2", ActionOutcome::Success),
        action("upload", "macos", "v1", ActionOutcome::Success),
        action("download", "linux", "v1", ActionOutcome::Success),
        action("upload", "linux", "v3", ActionOutcome::Success),
        action("upload", "linux", "v1", ActionOutcome::Cancelled),
    ]
    .into_iter()
    .enumerate()
    {
        observe_action(
            &tx,
            APP,
            5 + offset as i64,
            1_001,
            candidate,
            None,
            Some(&policy),
        )
        .unwrap();
    }
    observe_action(
        &tx,
        "foreign.app",
        13,
        1_001,
        action("upload", "linux", "v1", ActionOutcome::Success),
        None,
        Some(&policy),
    )
    .unwrap();
    assert!(list_notifications(&tx, APP, 0, 100).unwrap().is_empty());

    for sequence in 14..=17 {
        let outcome = if sequence == 14 {
            ActionOutcome::Failure
        } else {
            ActionOutcome::Success
        };
        observe_action(
            &tx,
            APP,
            sequence,
            1_002,
            action("upload", "linux", "v1", outcome),
            None,
            Some(&policy),
        )
        .unwrap();
        if sequence < 17 {
            assert!(list_notifications(&tx, APP, 0, 100).unwrap().is_empty());
        }
    }
    // Current is 2/4 and baseline is 1/4, exactly a 25-point increase.
    let receipts = list_notifications(&tx, APP, 0, 100).unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].rule, NotificationRule::ReleaseRegression);
    assert_eq!(receipts[0].observed_at_unix_ms, 1_002);
    assert!(list_notifications(&tx, "foreign.app", 0, 100)
        .unwrap()
        .is_empty());
    tx.commit().unwrap();
}

#[test]
fn span_threshold_is_scoped_and_window_trigger_rolls_back_with_processing() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    let policy = SpanThresholdPolicy::new("publish", 1_000, 2, 50).unwrap();
    let span = |name, duration_nanos| SpanObservation {
        name,
        duration_nanos,
    };

    let tx = connection.transaction().unwrap();
    observe_span(&tx, APP, 1, 10, span("download", 500), &policy).unwrap();
    observe_span(&tx, APP, 2, 20, span("publish", 50), &policy).unwrap();
    assert!(list_notifications(&tx, APP, 0, 100).unwrap().is_empty());
    tx.commit().unwrap();

    let tx = connection.transaction().unwrap();
    observe_span(&tx, APP, 3, 30, span("publish", 25), &policy).unwrap();
    assert_eq!(list_notifications(&tx, APP, 0, 100).unwrap().len(), 1);
    tx.rollback().unwrap();
    assert!(list_notifications(&connection, APP, 0, 100)
        .unwrap()
        .is_empty());

    let tx = connection.transaction().unwrap();
    observe_span(&tx, APP, 3, 30, span("publish", 25), &policy).unwrap();
    observe_span(&tx, APP, 4, 31, span("publish", 200), &policy).unwrap();
    observe_span(&tx, APP, 5, 1_001, span("publish", 25), &policy).unwrap();
    observe_span(&tx, APP, 6, 1_002, span("publish", 24), &policy).unwrap();
    let receipts = list_notifications(&tx, APP, 0, 100).unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].rule, NotificationRule::PerformanceThreshold);
    assert_eq!(receipts[0].observed_at_unix_ms, 30);
    tx.commit().unwrap();
}

#[test]
fn heartbeat_restart_and_rollback_preserve_once_per_missing_cycle() {
    let path = TempDb::new();
    let policy = HeartbeatPolicy::new(1_000).unwrap();
    let mut before_restart = path.open();
    init(&mut before_restart);
    let tx = before_restart.transaction().unwrap();
    assert!(!tick_heartbeat(&tx, APP, 5_000, policy).unwrap());
    assert!(observe_heartbeat(&tx, APP, 27, 10_000).unwrap());
    assert!(observe_heartbeat(&tx, "foreign.app", 28, 12_000).unwrap());
    assert!(observe_heartbeat(&tx, APP, 29, 10_000).unwrap());
    assert!(!observe_heartbeat(&tx, APP, 27, 10_000).unwrap());
    tx.commit().unwrap();
    drop(before_restart);

    let mut after_restart = path.open();
    let tx = after_restart.transaction().unwrap();
    assert!(!tick_heartbeat(&tx, APP, 9_000, policy).unwrap());
    assert!(!tick_heartbeat(&tx, APP, 10_999, policy).unwrap());
    assert!(tick_heartbeat(&tx, APP, 11_000, policy).unwrap());
    tx.rollback().unwrap();
    assert!(list_notifications(&after_restart, APP, 0, 100)
        .unwrap()
        .is_empty());

    let tx = after_restart.transaction().unwrap();
    assert!(tick_heartbeat(&tx, APP, 11_005, policy).unwrap());
    assert!(!tick_heartbeat(&tx, "foreign.app", 11_005, policy).unwrap());
    let sequence: i64 = tx
        .query_row(
            "SELECT journal_sequence FROM error_notifications WHERE app_id = ?1",
            [APP],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(sequence, 29);
    tx.commit().unwrap();
    drop(after_restart);

    let mut restarted_again = path.open();
    let tx = restarted_again.transaction().unwrap();
    assert!(!observe_heartbeat(&tx, APP, 30, 9_999).unwrap());
    assert!(!observe_heartbeat(&tx, APP, 31, 10_000).unwrap());
    assert!(!tick_heartbeat(&tx, APP, 14_000, policy).unwrap());
    assert!(observe_heartbeat(&tx, APP, 33, 14_001).unwrap());
    assert!(!tick_heartbeat(&tx, APP, 15_000, policy).unwrap());
    assert!(tick_heartbeat(&tx, APP, 15_001, policy).unwrap());
    let receipts = list_notifications(&tx, APP, 0, 100).unwrap();
    assert_eq!(receipts.len(), 2);
    assert_eq!(receipts[0].rule, NotificationRule::MissingHeartbeat);
    assert_eq!(receipts[0].observed_at_unix_ms, 11_005);
    assert_eq!(receipts[1].observed_at_unix_ms, 15_001);
    assert_eq!(receipts[0].fingerprint, receipts[1].fingerprint);
    assert!(list_notifications(&tx, "foreign.app", 0, 100)
        .unwrap()
        .is_empty());
    assert_eq!(
        expire_notifications(&tx, APP, 12_000, 15_010, 200).unwrap(),
        1
    );
    assert_eq!(prune_expired_errors(&tx, APP, 12_000, 200).unwrap(), 0);
    assert_eq!(list_notifications(&tx, APP, 0, 100).unwrap().len(), 1);
    tx.commit().unwrap();
}

#[test]
fn heartbeat_upgrade_preserves_aggregate_receipts_and_initializes_watermarks() {
    let mut connection = Connection::open_in_memory().unwrap();
    let previous = include_str!("outbox-schema.sql").replace(", 'missing_heartbeat'", "");
    connection.execute_batch(&previous).unwrap();
    let group = fingerprint(APP, "previous-alert");
    connection
        .execute(
            "INSERT INTO error_notifications
            (id, journal_sequence, app_id, fingerprint, rule, occurred_at, severity, ready_at,
             attempts, delivered_at)
         VALUES (19, 19, ?1, ?2, 'release_regression', 100, 4, 101, 2, 105)",
            params![APP, group.as_bytes()],
        )
        .unwrap();
    init(&mut connection);

    assert!(matches!(
        HeartbeatPolicy::new(999),
        Err(StoreError::InvalidHeartbeatPolicy)
    ));
    assert!(matches!(
        HeartbeatPolicy::new(604_800_001),
        Err(StoreError::InvalidHeartbeatPolicy)
    ));
    let policy = HeartbeatPolicy::new(1_000).unwrap();
    let tx = connection.transaction().unwrap();
    assert!(observe_heartbeat(&tx, APP, 20, 200).unwrap());
    assert!(tick_heartbeat(&tx, APP, 1_200, policy).unwrap());
    tx.commit().unwrap();
    let receipts = list_notifications(&connection, APP, 0, 100).unwrap();
    assert_eq!(receipts.len(), 2);
    assert_eq!(receipts[0].id, 19);
    assert_eq!(receipts[0].status, NotificationStatus::Sent);
    assert_eq!(receipts[0].attempts, 2);
    assert_eq!(receipts[1].id, 20);
    assert_eq!(receipts[1].rule, NotificationRule::MissingHeartbeat);
}

#[test]
fn operational_alerts_are_durable_scoped_edges_and_ignore_late_observations() {
    let path = TempDb::new();
    let mut before_restart = path.open();
    init(&mut before_restart);
    let storage = OperationalAlertKind::StoragePressure;
    let security = OperationalAlertKind::IngestionSecurityFailures;
    let tx = before_restart.transaction().unwrap();
    assert!(!observe_operational_alert(&tx, APP, storage, false, 1).unwrap());
    assert!(observe_operational_alert(&tx, APP, storage, true, 10).unwrap());
    tx.rollback().unwrap();
    assert!(list_notifications(&before_restart, APP, 0, 100)
        .unwrap()
        .is_empty());

    let tx = before_restart.transaction().unwrap();
    assert!(observe_operational_alert(&tx, APP, storage, true, 10).unwrap());
    assert!(!observe_operational_alert(&tx, APP, storage, true, 12).unwrap());
    assert!(!observe_operational_alert(&tx, APP, storage, false, 12).unwrap());
    assert!(!observe_operational_alert(&tx, APP, storage, false, 9).unwrap());
    assert!(observe_operational_alert(&tx, APP, security, true, 12).unwrap());
    assert!(observe_operational_alert(&tx, "foreign.app", storage, true, 12).unwrap());
    tx.commit().unwrap();
    drop(before_restart);

    let mut reopened = path.open();
    let tx = reopened.transaction().unwrap();
    assert!(!observe_operational_alert(&tx, APP, storage, true, 13).unwrap());
    assert!(!observe_operational_alert(&tx, APP, storage, false, 15).unwrap());
    assert!(!observe_operational_alert(&tx, APP, storage, true, 14).unwrap());
    assert!(observe_operational_alert(&tx, APP, storage, true, 16).unwrap());
    let receipts = list_notifications(&tx, APP, 0, 100).unwrap();
    assert_eq!(receipts.len(), 3);
    assert_eq!(receipts[0].rule, NotificationRule::StoragePressure);
    assert_eq!(
        receipts[1].rule,
        NotificationRule::IngestionSecurityFailures
    );
    assert_eq!(receipts[2].rule, NotificationRule::StoragePressure);
    assert_eq!(receipts[2].observed_at_unix_ms, 16);
    assert_eq!(receipts[2].fingerprint, receipts[0].fingerprint);
    assert_ne!(receipts[2].fingerprint, receipts[1].fingerprint);
    assert_eq!(
        list_notifications(&tx, "foreign.app", 0, 100)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(expire_notifications(&tx, APP, 17, 18, 200).unwrap(), 3);
    assert_eq!(prune_expired_errors(&tx, APP, 17, 200).unwrap(), 0);
    assert!(list_notifications(&tx, APP, 0, 100).unwrap().is_empty());
    assert!(!observe_operational_alert(&tx, APP, storage, true, 20).unwrap());
    tx.commit().unwrap();
}

#[test]
fn operational_receipt_source_migrates_and_keeps_journal_keys_separate() {
    let mut connection = Connection::open_in_memory().unwrap();
    let previous = include_str!("outbox-schema.sql")
        .replace("    source_kind TEXT NOT NULL DEFAULT 'journal' CHECK (source_kind IN ('journal', 'operational')),\n", "")
        .replace(", 'storage_pressure', 'ingestion_security_failures'", "")
        .replace("    CHECK ((source_kind = 'operational') = (rule IN ('storage_pressure', 'ingestion_security_failures'))),\n", "")
        .replace("UNIQUE (source_kind, journal_sequence, rule)", "UNIQUE (journal_sequence, rule)");
    connection.execute_batch(&previous).unwrap();
    let group = fingerprint(APP, "previous-alert");
    connection
        .execute(
            "INSERT INTO error_notifications
            (id, journal_sequence, app_id, fingerprint, rule, occurred_at, severity, ready_at)
         VALUES (9, 10, ?1, ?2, 'missing_heartbeat', 100, 4, 101)",
            params![APP, group.as_bytes()],
        )
        .unwrap();
    init(&mut connection);

    let tx = connection.transaction().unwrap();
    assert!(
        observe_operational_alert(&tx, APP, OperationalAlertKind::StoragePressure, true, 102)
            .unwrap()
    );
    tx.commit().unwrap();
    let first = claim(&mut connection, 105, 50).unwrap();
    let second = claim(&mut connection, 105, 50).unwrap();
    assert!(first.idempotency_key().starts_with("error/v1/"));
    assert!(first.idempotency_key().ends_with("/10/missing_heartbeat"));
    let key = second.idempotency_key();
    assert!(key.starts_with("operational/v1/"));
    assert!(key.ends_with("/10/storage_pressure"));
    let tx = connection.transaction().unwrap();
    assert!(retry_notification(&tx, &second, 106, 0).unwrap());
    tx.commit().unwrap();
    let mut seen_same_key = false;
    while let Some(claimed) = claim(&mut connection, 1_106, 50) {
        seen_same_key |= claimed.idempotency_key() == key;
    }
    assert!(seen_same_key);
}

fn enqueue_for_cooldown(
    connection: &mut Connection,
    app: &str,
    group: Fingerprint,
    sequence: i64,
    now: u64,
    rule: NotificationRule,
) {
    let tx = connection.transaction().unwrap();
    let observation = observation(group, now, now, Severity::Warn);
    outbox::enqueue(&tx, app, sequence, observation, rule).unwrap();
    tx.commit().unwrap();
}

fn claim_with_cooldown(
    connection: &mut Connection,
    now: u64,
    policy: NotificationCooldown,
) -> Option<Notification> {
    let tx = connection.transaction().unwrap();
    let result = claim_notification_with_cooldown(&tx, now, 50, policy).unwrap();
    tx.commit().unwrap();
    result
}

#[test]
fn cooldown_groups_due_siblings_and_keeps_urgent_rules_immediate() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    let policy = NotificationCooldown::new(1_000).unwrap();
    let key = fingerprint(APP, "example");
    let other_key = fingerprint(APP, "other");
    let noisy = NotificationRule::CountBurst;
    enqueue_for_cooldown(&mut connection, APP, key, 1, 100, noisy);
    enqueue_for_cooldown(&mut connection, APP, key, 2, 101, noisy);
    let initial = claim_with_cooldown(&mut connection, 101, policy).unwrap();
    assert_eq!(initial.grouped_count(), 1);
    let tx = connection.transaction().unwrap();
    assert!(complete_notification(&tx, &initial, 102).unwrap());
    tx.commit().unwrap();

    enqueue_for_cooldown(&mut connection, APP, key, 3, 103, noisy);
    enqueue_for_cooldown(&mut connection, APP, other_key, 4, 103, noisy);
    enqueue_for_cooldown(&mut connection, "foreign.app", key, 5, 103, noisy);
    for (index, critical) in [
        NotificationRule::New,
        NotificationRule::Returning,
        NotificationRule::SeverityEscalation,
        NotificationRule::Fatal,
    ]
    .into_iter()
    .enumerate()
    {
        enqueue_for_cooldown(&mut connection, APP, key, 6 + index as i64, 103, critical);
    }
    let other_fingerprint = claim_with_cooldown(&mut connection, 103, policy).unwrap();
    let other_app = claim_with_cooldown(&mut connection, 103, policy).unwrap();
    assert_eq!(other_fingerprint.fingerprint(), other_key);
    assert_eq!(other_app.app_id(), "foreign.app");
    let tx = connection.transaction().unwrap();
    assert!(complete_notification(&tx, &other_fingerprint, 104).unwrap());
    assert!(complete_notification(&tx, &other_app, 104).unwrap());
    tx.commit().unwrap();
    for critical in [
        NotificationRule::New,
        NotificationRule::Returning,
        NotificationRule::SeverityEscalation,
        NotificationRule::Fatal,
    ] {
        let claim = claim_with_cooldown(&mut connection, 103, policy).unwrap();
        assert_eq!(claim.rule(), critical);
        assert_eq!(claim.grouped_count(), 0);
        let tx = connection.transaction().unwrap();
        assert!(complete_notification(&tx, &claim, 104).unwrap());
        tx.commit().unwrap();
    }
    let receipts = list_notifications(&connection, APP, 0, 100).unwrap();
    assert_eq!(receipts[0].status, NotificationStatus::Sent);
    assert_eq!(receipts[0].grouped_count, 1);
    assert_eq!(receipts[1].status, NotificationStatus::Grouped);
    assert_eq!(receipts[1].grouped_into, Some(receipts[0].id));
    assert_eq!(receipts[1].terminal_at_unix_ms, Some(101));
    assert_eq!(receipts[1].attempts, 0);
    assert_eq!(receipts[2].status, NotificationStatus::Pending);
    assert!(claim_with_cooldown(&mut connection, 1_100, policy).is_none());
    assert_eq!(
        claim_with_cooldown(&mut connection, 1_101, policy)
            .unwrap()
            .idempotency_key()
            .rsplit('/')
            .nth(1),
        Some("3")
    );
}

#[test]
fn claim_group_and_lease_rollback_together_and_retry_keeps_frozen_summary() {
    let path = TempDb::new();
    let mut connection = path.open();
    init(&mut connection);
    let policy = NotificationCooldown::new(5_000).unwrap();
    let group = fingerprint(APP, "example");
    let rule = NotificationRule::FailureRate;
    enqueue_for_cooldown(&mut connection, APP, group, 1, 10, rule);
    enqueue_for_cooldown(&mut connection, APP, group, 2, 11, rule);
    let tx = connection.transaction().unwrap();
    let temporary = claim_notification_with_cooldown(&tx, 12, 50, policy)
        .unwrap()
        .unwrap();
    assert_eq!(temporary.grouped_count(), 1);
    tx.rollback().unwrap();
    assert!(list_notifications(&connection, APP, 0, 100)
        .unwrap()
        .iter()
        .all(|receipt| receipt.status == NotificationStatus::Pending
            && receipt.grouped_into.is_none()));

    let parent = claim_with_cooldown(&mut connection, 12, policy).unwrap();
    let key = parent.idempotency_key();
    let tx = connection.transaction().unwrap();
    assert!(retry_notification(&tx, &parent, 13, 0).unwrap());
    // Retention can remove the grouped child without rewriting the parent's
    // summary that was sent (or may have been accepted) on a previous attempt.
    assert_eq!(prune_expired_errors(&tx, APP, 20, 200).unwrap(), 0);
    tx.commit().unwrap();
    enqueue_for_cooldown(&mut connection, APP, group, 3, 15, rule);
    drop(connection);

    let mut reopened = path.open();
    assert!(claim_with_cooldown(&mut reopened, 1_012, policy).is_none());
    let retry = claim_with_cooldown(&mut reopened, 1_013, policy).unwrap();
    assert_eq!(retry.idempotency_key(), key);
    assert_eq!(retry.grouped_count(), 1);
    assert_eq!(retry.attempt(), 2);
    let remaining = list_notifications(&reopened, APP, 0, 100).unwrap();
    assert_eq!(remaining.len(), 2);
    assert_eq!(remaining[1].status, NotificationStatus::Pending);
}

#[test]
fn cooldown_limits_each_summary_and_leaves_excess_receipts_pending() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    let policy = NotificationCooldown::new(1_000).unwrap();
    let group = fingerprint(APP, "example");
    for seq in 1..=104 {
        enqueue_for_cooldown(
            &mut connection,
            APP,
            group,
            seq,
            1,
            NotificationRule::CountBurst,
        );
    }
    let summary = claim_with_cooldown(&mut connection, 1, policy).unwrap();
    assert_eq!(summary.grouped_count(), 100);
    let tx = connection.transaction().unwrap();
    assert!(complete_notification(&tx, &summary, 2).unwrap());
    tx.commit().unwrap();
    let receipts = list_notifications(&connection, APP, 0, 200).unwrap();
    assert_eq!(
        receipts
            .iter()
            .filter(|row| row.status == NotificationStatus::Grouped)
            .count(),
        100
    );
    assert_eq!(
        receipts
            .iter()
            .filter(|row| row.status == NotificationStatus::Pending)
            .count(),
        3
    );
    assert!(claim_with_cooldown(&mut connection, 1_000, policy).is_none());
    assert_eq!(
        claim_with_cooldown(&mut connection, 1_001, policy)
            .unwrap()
            .grouped_count(),
        2
    );
}

#[test]
fn upgrade_to_cooldown_preserves_existing_operational_receipt() {
    let mut connection = Connection::open_in_memory().unwrap();
    let current = include_str!("outbox-schema.sql");
    let previous = current
        .lines()
        .filter(|line| {
            !line.contains("grouped_") && !line.trim_start().starts_with("AND delivered_at IS NULL")
        })
        .collect::<Vec<_>>()
        .join("\n");
    connection.execute_batch(&previous).unwrap();
    let fingerprint = fingerprint(APP, "previous-alert");
    connection
        .execute(
            "INSERT INTO error_notifications
            (id, journal_sequence, source_kind, app_id, fingerprint, rule, occurred_at,
             severity, ready_at, attempts, leased_until)
         VALUES (19, 19, 'operational', ?1, ?2, 'storage_pressure', 100, 4, 101, 2, 110)",
            params![APP, fingerprint.as_bytes()],
        )
        .unwrap();
    init(&mut connection);
    let policy = NotificationCooldown::new(1_000).unwrap();
    assert!(claim_with_cooldown(&mut connection, 109, policy).is_none());
    let previous = claim_with_cooldown(&mut connection, 110, policy).unwrap();
    assert_eq!(previous.attempt(), 3);
    assert_eq!(previous.grouped_count(), 0);
    assert!(previous.idempotency_key().starts_with("operational/v1/"));
}

#[test]
fn cooldown_table_cap_keeps_urgent_delivery_and_queues_new_noisy_groups() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    connection
        .execute(
            "WITH RECURSIVE seq(id) AS (
             SELECT 1 UNION ALL SELECT id + 1 FROM seq WHERE id < 4096
         )
         INSERT INTO notification_cooldowns (app_id, fingerprint, rule, next_allowed_at)
         SELECT printf('app-%d', id), zeroblob(32), 'count_burst', 2000 FROM seq",
            [],
        )
        .unwrap();
    let group = fingerprint(APP, "test");
    let policy = NotificationCooldown::new(1_000).unwrap();
    enqueue_for_cooldown(
        &mut connection,
        APP,
        group,
        1,
        1_000,
        NotificationRule::CountBurst,
    );
    enqueue_for_cooldown(
        &mut connection,
        APP,
        group,
        2,
        1_000,
        NotificationRule::Fatal,
    );
    let urgent = claim_with_cooldown(&mut connection, 1_000, policy).unwrap();
    assert_eq!(urgent.rule(), NotificationRule::Fatal);
    let tx = connection.transaction().unwrap();
    assert!(complete_notification(&tx, &urgent, 1_001).unwrap());
    tx.commit().unwrap();
    assert!(claim_with_cooldown(&mut connection, 1_999, policy).is_none());
    assert_eq!(
        claim_with_cooldown(&mut connection, 2_000, policy)
            .unwrap()
            .rule(),
        NotificationRule::CountBurst
    );
}

#[test]
fn portal_reports_count_recent_receipts_without_alert_policy_and_keep_legacy_coverage() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);

    let now = 40 * HOUR_MS;
    let group = fingerprint(APP, "import.failed");
    write(
        &mut connection,
        APP,
        1,
        observation(group, now, now, Severity::Error),
    );
    connection
        .execute_batch("DROP TABLE error_report_hours; DROP TABLE error_report_details;")
        .unwrap();
    init(&mut connection);
    let legacy = error_report(&connection, APP, group, now + HOUR_MS)
        .unwrap()
        .unwrap();
    assert_eq!(legacy.code, None);
    assert_eq!(legacy.recent_count, None);
    assert_eq!(legacy.summary.count, 1);

    let identity = ErrorIdentity {
        code: "import.failed",
        component: "component",
    };
    let tx = connection.transaction().unwrap();
    let receipt = now + 24 * HOUR_MS;
    let current = observation(group, now, receipt, Severity::Critical);
    assert!(matches!(
        apply_observation_with_identity(&tx, APP, 2, current, None, None, identity).unwrap(),
        ApplyOutcome::Applied(_)
    ));
    assert_eq!(
        apply_observation_with_identity(&tx, APP, 2, current, None, None, identity).unwrap(),
        ApplyOutcome::Duplicate
    );
    let backfill = observation(group, now, receipt - HOUR_MS, Severity::Error);
    apply_observation_with_identity(&tx, APP, 3, backfill, None, None, identity).unwrap();
    tx.commit().unwrap();

    let report = error_report(&connection, APP, group, receipt + HOUR_MS)
        .unwrap()
        .unwrap();
    assert_eq!(report.code.as_deref(), Some("import.failed"));
    assert_eq!(report.component.as_deref(), Some("component"));
    assert_eq!(report.recent_count, Some(2));
    assert_eq!(report.summary.count, 3);
    assert_eq!(report.sample_sequence, Some(2));
    assert_eq!(report.sample_received, Some(receipt as i64));
    assert!(
        error_report(&connection, "another.app", group, receipt + HOUR_MS)
            .unwrap()
            .is_none()
    );
}

#[test]
fn portal_inbox_filters_by_app_status_severity_and_identity_and_pages_by_frequency() {
    let mut connection = Connection::open_in_memory().unwrap();
    init(&mut connection);
    let now = 50 * HOUR_MS;
    let first = fingerprint(APP, "import.failed");
    let second = fingerprint(APP, "export.failed");
    let hidden = fingerprint(APP, "save.failed");
    let foreign = fingerprint("other.app", "load.failed");
    let tx = connection.transaction().unwrap();
    for (sequence, app, group, code, received) in [
        (1, APP, first, "import.failed", now),
        (2, APP, first, "import.failed", now),
        (3, APP, second, "export.failed", now + 100),
        (4, APP, hidden, "save.failed", now + 200),
        (5, "other.app", foreign, "load.failed", now + 300),
    ] {
        apply_observation_with_identity(
            &tx,
            app,
            sequence,
            observation(group, received, received, Severity::Critical),
            None,
            None,
            ErrorIdentity {
                code,
                component: "component",
            },
        )
        .unwrap();
    }
    apply_action(&tx, APP, hidden, Action::Resolve, now + 500).unwrap();
    tx.commit().unwrap();

    let mut filter = ReportFilter {
        status: ReportStatus::Active,
        severity: Some(Severity::Critical),
        search: "FAILED",
        sort_by_recent: true,
        window_end: now + HOUR_MS,
        after: None,
    };
    let reports = list_error_reports(&connection, APP, &filter, 1).unwrap();
    assert_eq!(reports[0].summary.fingerprint, first);
    filter.after = Some(ReportCursor {
        fingerprint: first,
        last_received: now,
        recent_count: Some(2),
    });
    let reports = list_error_reports(&connection, APP, &filter, 5).unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].summary.fingerprint, second);
    filter.after = None;
    filter.search = "import";
    assert_eq!(
        list_error_reports(&connection, APP, &filter, 5)
            .unwrap()
            .len(),
        1
    );
    filter.severity = Some(Severity::Error);
    assert!(list_error_reports(&connection, APP, &filter, 5)
        .unwrap()
        .is_empty());
}
