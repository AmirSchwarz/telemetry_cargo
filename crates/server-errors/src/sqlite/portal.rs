use super::{
    apply_observation_with_details, read_summary, status_label, validate_id, ApplyOutcome,
    BurstPolicy, ErrorDimensions, Fingerprint, Observation, Severity, Status, StoreError, Summary,
    MAX_LIST_LIMIT,
};
use rusqlite::{named_params, params, Connection, OptionalExtension, Row, Transaction};

pub const HOUR_MS: u64 = 3_600_000;
pub const REPORT_WINDOW_MS: u64 = 24 * HOUR_MS;

#[derive(Clone, Copy)]
pub struct ErrorIdentity<'a> {
    pub code: &'a str,
    pub component: &'a str,
}

/// Apply one error along with the normalized identifiers used to group it.
pub fn apply_observation_with_identity(
    transaction: &Transaction<'_>,
    app_id: &str,
    journal_sequence: i64,
    observation: Observation,
    dimensions: Option<ErrorDimensions<'_>>,
    burst_policy: Option<BurstPolicy>,
    identity: ErrorIdentity<'_>,
) -> Result<ApplyOutcome, StoreError> {
    for identifier in [identity.code, identity.component] {
        validate_id(identifier).map_err(|_| super::DomainError::InvalidIdentifier)?;
    }
    let outcome = apply_observation_with_details(
        transaction,
        app_id,
        journal_sequence,
        observation,
        dimensions,
        burst_policy,
    )?;
    if matches!(outcome, ApplyOutcome::Applied(_)) {
        transaction.execute(
            "UPDATE error_report_details
             SET code = ?3, component = ?4, sample_sequence = ?5, sample_received = ?6
             WHERE app_id = ?1 AND fingerprint = ?2
               AND (sample_sequence IS NULL OR (sample_received, sample_sequence) < (?6, ?5))",
            params![
                app_id,
                observation.fingerprint.as_bytes(),
                identity.code,
                identity.component,
                journal_sequence,
                observation.received_at_unix_ms,
            ],
        )?;
    }
    Ok(outcome)
}

pub(super) fn record_hour(
    transaction: &Transaction<'_>,
    app_id: &str,
    observation: Observation,
    previous_last_received: Option<u64>,
    latest_received: u64,
) -> Result<(), StoreError> {
    let fingerprint = observation.fingerprint.as_bytes();
    transaction.execute(
        "INSERT INTO error_report_details (app_id, fingerprint, legacy_through)
         VALUES (?1, ?2, ?3) ON CONFLICT (app_id, fingerprint) DO NOTHING",
        params![app_id, fingerprint, previous_last_received],
    )?;
    let hour = observation.received_at_unix_ms / HOUR_MS * HOUR_MS;
    let oldest_hour = (latest_received / HOUR_MS * HOUR_MS).saturating_sub(REPORT_WINDOW_MS);
    if hour >= oldest_hour {
        transaction.execute(
            "INSERT INTO error_report_hours (app_id, fingerprint, hour_start, occurrences)
             VALUES (?1, ?2, ?3, 1)
             ON CONFLICT (app_id, fingerprint, hour_start) DO UPDATE SET
                 occurrences = occurrences + 1",
            params![app_id, fingerprint, hour],
        )?;
    }
    if previous_last_received.is_none_or(|previous| previous / HOUR_MS != latest_received / HOUR_MS)
    {
        transaction.execute(
            "DELETE FROM error_report_hours
             WHERE app_id = ?1 AND fingerprint = ?2 AND hour_start < ?3",
            params![app_id, fingerprint, oldest_hour],
        )?;
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct ErrorReport {
    pub summary: Summary,
    pub code: Option<String>,
    pub component: Option<String>,
    pub sample_sequence: Option<i64>,
    pub sample_received: Option<i64>,
    /// None means pre-upgrade data may contribute to this window.
    pub recent_count: Option<u64>,
}

#[derive(Clone, Copy)]
pub enum ReportStatus {
    Active,
    All,
    Exact(Status),
}

#[derive(Clone, Copy)]
pub struct ReportCursor {
    pub last_received: u64,
    pub recent_count: Option<u64>,
    pub fingerprint: Fingerprint,
}

pub struct ReportFilter<'a> {
    pub status: ReportStatus,
    pub severity: Option<Severity>,
    pub search: &'a str,
    pub sort_by_recent: bool,
    pub window_end: u64,
    pub after: Option<ReportCursor>,
}

const REPORT_SELECT: &str = "
    SELECT groups.fingerprint, groups.status, groups.status_since, groups.first_occurred,
           groups.last_occurred, groups.last_received, groups.count, groups.highest_severity,
           details.code, details.component, details.sample_sequence, details.sample_received,
           CASE WHEN details.legacy_through >= :start
                OR (details.app_id IS NULL AND groups.last_received >= :start) THEN NULL
                ELSE COALESCE((
                    SELECT SUM(hour.occurrences) FROM error_report_hours AS hour
                    WHERE hour.app_id = groups.app_id AND hour.fingerprint = groups.fingerprint
                      AND hour.hour_start >= :start AND hour.hour_start < :end
                ), 0) END AS recent_count
    FROM error_groups AS groups
    LEFT JOIN error_report_details AS details USING (app_id, fingerprint)
    WHERE groups.app_id = :app";

pub fn error_report(
    connection: &Connection,
    app_id: &str,
    fingerprint: Fingerprint,
    window_end: u64,
) -> Result<Option<ErrorReport>, StoreError> {
    let query = format!("{REPORT_SELECT} AND groups.fingerprint = :fingerprint");
    connection
        .query_row(
            &query,
            named_params! {
                ":app": app_id,
                ":fingerprint": fingerprint.as_bytes(),
                ":start": window_end.saturating_sub(REPORT_WINDOW_MS),
                ":end": window_end,
            },
            read_report,
        )
        .optional()
        .map_err(Into::into)
}

pub fn list_error_reports(
    connection: &Connection,
    app_id: &str,
    filter: &ReportFilter<'_>,
    limit: usize,
) -> Result<Vec<ErrorReport>, StoreError> {
    if !(1..=MAX_LIST_LIMIT).contains(&limit) {
        return Err(StoreError::InvalidListLimit);
    }
    let status = match filter.status {
        ReportStatus::Active => "active",
        ReportStatus::All => "all",
        ReportStatus::Exact(status) => status_label(status),
    };
    let cursor = filter.after.as_ref();
    let cursor_rank = if filter.sort_by_recent {
        cursor
            .and_then(|cursor| cursor.recent_count)
            .map_or(-1, |count| count as i64)
    } else {
        0
    };
    let query = format!(
        "WITH reports AS (
             {REPORT_SELECT}
             AND (:status = 'all' OR groups.status = :status
                  OR (:status = 'active' AND groups.status NOT IN ('ignored', 'resolved')))
             AND (:severity IS NULL OR groups.highest_severity = :severity)
             AND (:search = '' OR instr(lower(details.code), lower(:search)) > 0
                  OR instr(lower(details.component), lower(:search)) > 0)
         ), ranked AS (
             SELECT *, CASE WHEN :sort THEN COALESCE(recent_count, -1) ELSE 0 END AS rank
             FROM reports
         )
         SELECT * FROM ranked
         WHERE :after IS NULL OR (rank, last_received, fingerprint) < (:rank, :received, :after)
         ORDER BY rank DESC, last_received DESC, fingerprint DESC LIMIT :limit"
    );
    let mut statement = connection.prepare_cached(&query)?;
    let rows = statement.query_map(
        named_params! {
            ":app": app_id,
            ":start": filter.window_end.saturating_sub(REPORT_WINDOW_MS),
            ":end": filter.window_end,
            ":status": status,
            ":severity": filter.severity.map(|severity| severity as u8),
            ":search": filter.search,
            ":sort": filter.sort_by_recent,
            ":after": cursor.map(|cursor| cursor.fingerprint.as_bytes()),
            ":rank": cursor_rank,
            ":received": cursor.map(|cursor| cursor.last_received),
            ":limit": limit,
        },
        read_report,
    )?;
    rows.collect::<Result<_, _>>().map_err(Into::into)
}

fn read_report(row: &Row<'_>) -> rusqlite::Result<ErrorReport> {
    Ok(ErrorReport {
        summary: read_summary(row)?,
        code: row.get(8)?,
        component: row.get(9)?,
        sample_sequence: row.get(10)?,
        sample_received: row.get(11)?,
        recent_count: row.get(12)?,
    })
}
