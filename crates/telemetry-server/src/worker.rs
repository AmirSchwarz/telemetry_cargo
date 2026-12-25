use crate::credentials::CredentialManager;
use crate::disk;
use rusqlite::{Connection, Transaction, TransactionBehavior};
use serde::Deserialize;
use server_errors::{sqlite, DomainError, Fingerprint, Observation, Severity};
use server_storage::{
    Journal, PendingRecord, QuotaPressure, RetentionRule, SealError, SealLimits, Signal,
};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const PROCESS_BATCH: u32 = 256;
const PRUNE_BATCH: u32 = 1024;
const RETIRE_BATCH: u32 = 32;
const COMPACTION_INTERVAL: Duration = Duration::from_secs(60);
const COMPACTION_BYTES: u64 = 16 * 1024 * 1024;
const CLEANUP_BATCH: u32 = 8;
const RETENTION_INTERVAL: Duration = Duration::from_secs(60);
const ARCHIVE_ROWS: u32 = 8_192;
const ARCHIVE_BYTES: u64 = 16 * 1024 * 1024;
const SEAL_ROWS_PER_APP: usize = 512;
const MAX_SEAL_TARGET_ROWS: usize = 65_536;
const PRUNE_INTERVAL: Duration = Duration::from_secs(60 * 60);
const RETRY_HORIZON: Duration = Duration::from_secs(31 * 86_400);
const DISK_SAMPLE_INTERVAL: Duration = Duration::from_secs(10);
const SEAL_INTERVAL: Duration = Duration::from_secs(15 * 60);
const BACKLOG_DELAY: Duration = Duration::from_millis(5);

#[derive(Clone)]
pub struct ArchiveRetention {
    pub app_id: String,
    pub default_age: Option<Duration>,
    pub category_ages: BTreeMap<String, Duration>,
    pub archive_quota: Option<NonZeroU64>,
    pub category_quotas: BTreeMap<String, NonZeroU64>,
}

pub struct Worker {
    journal: Journal,
    operational: Connection,
    archive: PathBuf,
    pending: usize,
    seal_target_rows: usize,
    last_seal: Instant,
    seal_through: Option<i64>,
    monitor: Option<DiskMonitor>,
    last_prune: Option<Instant>,
    archive_retention: Vec<ArchiveRetention>,
    quota_eviction_enabled: bool,
    error_retention: Vec<(String, Duration)>,
    last_retention: Option<Instant>,
    last_error_retention: Option<Instant>,
    burst_policy: Option<sqlite::BurstPolicy>,
    alert_policies: crate::alert_policy::Rules,
    heartbeat: Option<(Vec<String>, sqlite::HeartbeatPolicy)>,
    last_heartbeat_check: Option<Instant>,
    operational_alerts: Option<OperationalAlerts>,
    compaction_enabled: bool,
    last_compaction: Option<Instant>,
    live_apps: Option<LiveAppDefaults>,
}

struct LiveAppDefaults {
    credentials: CredentialManager,
    starting_apps: usize,
    seen: BTreeSet<String>,
    archive: Option<ArchiveRetention>,
    fingerprints: Option<Duration>,
    checked: Option<Instant>,
}

impl Worker {
    pub fn new(
        journal: Journal,
        database: &Path,
        archive: PathBuf,
    ) -> Result<Self, sqlite::StoreError> {
        let mut connection = open_operational(database)?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        sqlite::install(&transaction)?;
        transaction.commit()?;
        let startup_watermark = journal.seal_watermark(true)?;
        Ok(Self {
            journal,
            operational: connection,
            archive,
            pending: 0,
            seal_target_rows: ARCHIVE_ROWS as usize,
            last_seal: Instant::now(),
            seal_through: Some(startup_watermark),
            monitor: None,
            last_prune: None,
            archive_retention: Vec::new(),
            quota_eviction_enabled: false,
            error_retention: Vec::new(),
            last_retention: None,
            last_error_retention: None,
            burst_policy: None,
            alert_policies: Default::default(),
            heartbeat: None,
            last_heartbeat_check: None,
            operational_alerts: None,
            compaction_enabled: false,
            last_compaction: None,
            live_apps: None,
        })
    }

    pub fn monitor_disk(
        &mut self,
        journal: PathBuf,
        quota_bytes: Option<NonZeroU64>,
        reserve: u64,
        storage_open: Arc<AtomicBool>,
    ) {
        self.monitor = Some(DiskMonitor {
            journal,
            rule: RetentionRule {
                max_age: None,
                quota_bytes,
            },
            reserve,
            storage_open,
            last_check: None,
            pressure: QuotaPressure::Healthy,
            reserve_available: true,
            can_compact: false,
        });
    }

    pub fn set_fleet_size(&mut self, applications: usize) {
        self.seal_target_rows =
            (applications * SEAL_ROWS_PER_APP).clamp(ARCHIVE_ROWS as usize, MAX_SEAL_TARGET_ROWS);
    }

    pub fn set_archive_retention(&mut self, policies: Vec<ArchiveRetention>) {
        self.archive_retention = policies;
    }

    pub fn set_live_app_defaults(
        &mut self,
        credentials: CredentialManager,
        starting_apps: usize,
        archive: Option<ArchiveRetention>,
        fingerprints: Option<Duration>,
    ) {
        self.live_apps = Some(LiveAppDefaults {
            credentials,
            starting_apps,
            seen: BTreeSet::new(),
            archive,
            fingerprints,
            checked: None,
        });
    }

    fn refresh_live_apps(&mut self) {
        let Some(defaults) = &mut self.live_apps else {
            return;
        };
        if defaults
            .checked
            .is_some_and(|checked| checked.elapsed() < Duration::from_secs(1))
        {
            return;
        }
        let Ok(current) = defaults.credentials.live_managed_app_ids() else {
            return;
        };
        defaults.checked = Some(Instant::now());
        for id in current {
            if !defaults.seen.insert(id.clone()) {
                continue;
            }
            if let Some(policy) = &defaults.archive {
                self.archive_retention.push(ArchiveRetention {
                    app_id: id.clone(),
                    ..policy.clone()
                });
                self.last_retention = None;
            }
            if let Some(age) = defaults.fingerprints {
                self.error_retention.push((id.clone(), age));
                self.last_error_retention = None;
            }
            if let Some((apps, _)) = &mut self.heartbeat {
                apps.push(id);
            }
        }
        let count = defaults.starting_apps + defaults.seen.len();
        self.set_fleet_size(count);
    }

    pub fn set_error_retention(&mut self, app_id: String, max_age: Duration) {
        self.error_retention.push((app_id, max_age));
    }

    pub fn enable_quota_eviction(&mut self, enabled: bool) {
        self.quota_eviction_enabled = enabled;
    }

    pub fn enable_compaction(&mut self, enabled: bool) {
        self.compaction_enabled = enabled;
    }

    pub fn set_burst_policy(&mut self, policy: Option<sqlite::BurstPolicy>) {
        self.burst_policy = policy;
    }

    pub fn set_alert_policies(&mut self, rules: crate::alert_policy::Rules) {
        self.alert_policies = rules;
    }

    pub fn set_heartbeat(&mut self, apps: Vec<String>, policy: sqlite::HeartbeatPolicy) {
        self.heartbeat = Some((apps, policy));
    }

    pub fn set_operational_alerts(
        &mut self,
        app_id: String,
        failure_threshold: Option<NonZeroU64>,
        failed_requests: Arc<std::sync::atomic::AtomicU64>,
    ) {
        self.operational_alerts = Some(OperationalAlerts {
            app_id,
            failure_threshold,
            failed_requests,
            pressure: None,
            window: None,
        });
    }

    /// Drive one worker at a time; each SQLite and filesystem step runs on
    /// the blocking pool. A failed operation is retried on the next tick.
    pub async fn run(self, ready: Arc<AtomicBool>) {
        let mut worker = self;
        loop {
            let result = tokio::task::spawn_blocking(move || {
                let result = worker.tick();
                (worker, result)
            })
            .await;
            let Ok((returned, result)) = result else {
                ready.store(false, Ordering::Relaxed);
                eprintln!("telemetry processing worker stopped");
                return;
            };
            worker = returned;
            ready.store(result.is_ok(), Ordering::Relaxed);
            let delay = match result {
                Ok(true) => BACKLOG_DELAY,
                Ok(false) => Duration::from_secs(1),
                Err(error) => {
                    eprintln!("telemetry background step failed ({error:?}); retrying");
                    Duration::from_secs(5)
                }
            };
            tokio::time::sleep(delay).await;
        }
    }

    pub fn tick(&mut self) -> Result<bool, WorkerError> {
        self.refresh_live_apps();
        // An already-retired file can release disk space during pressure.
        let more_retention = match self.apply_retention() {
            Ok(more) => more,
            Err(error) => {
                self.last_retention = Some(Instant::now());
                eprintln!("telemetry archive retention step failed ({error:?}); retrying");
                false
            }
        };

        let reserve_available = if let Some(monitor) = &mut self.monitor {
            let measured_excess = monitor.check(&self.archive)?;
            let reserve_available = monitor.reserve_available;
            if self.quota_eviction_enabled && measured_excess > 0 {
                if let Some(now) = unix_millis() {
                    if let Err(error) =
                        self.journal
                            .retire_archives_for_quota(measured_excess, now, RETIRE_BATCH)
                    {
                        eprintln!("telemetry quota eviction scheduling failed: {error}");
                    }
                }
            }
            reserve_available
        } else {
            true
        };
        if let Err(error) = self.check_operational_alerts() {
            eprintln!("telemetry operational alert step failed ({error:?}); retrying");
        }
        if !reserve_available {
            return Ok(more_retention);
        }
        let mut more_pruning = false;
        if self
            .last_prune
            .is_none_or(|last| last.elapsed() >= PRUNE_INTERVAL)
        {
            if let Ok(now) = SystemTime::now().duration_since(UNIX_EPOCH) {
                more_pruning = self.journal.prune_delivery_markers(
                    now.as_millis().min(i64::MAX as u128) as i64,
                    RETRY_HORIZON,
                    PRUNE_BATCH,
                )? == PRUNE_BATCH as usize;
            }
            if !more_pruning {
                self.last_prune = Some(Instant::now());
            }
        }
        let burst_policy = self.burst_policy;
        let alerts = &self.alert_policies;
        let heartbeat = self.heartbeat.is_some();
        let seal_through = self.seal_through;
        let mut newly_pending = 0;
        let processed = self
            .journal
            .process_pending(PROCESS_BATCH, |transaction, row| {
                process(
                    transaction,
                    row,
                    burst_policy,
                    alerts.get(row.app_id),
                    heartbeat,
                )?;
                newly_pending +=
                    usize::from(seal_through.is_none_or(|through| row.sequence > through));
                Ok::<_, WorkerError>(())
            })?;
        self.pending += newly_pending;
        let more_error_retention = if processed < PROCESS_BATCH as usize {
            match self.expire_errors() {
                Ok(more) => more,
                Err(error) => {
                    self.last_error_retention = Some(Instant::now());
                    eprintln!("telemetry error retention step failed ({error:?}); retrying");
                    false
                }
            }
        } else {
            false
        };
        if processed < PROCESS_BATCH as usize {
            self.check_heartbeats()?;
        }
        if self.seal_through.is_none()
            && (self.pending >= self.seal_target_rows
                || self.last_seal.elapsed() >= SEAL_INTERVAL
                || !self.journal.has_seal_headroom()?)
        {
            self.seal_through = Some(self.journal.seal_watermark(false)?);
            self.pending = 0;
            self.last_seal = Instant::now();
        }
        if let Some(through) = self.seal_through {
            let finished = self
                .journal
                .seal_next_through(
                    &self.archive,
                    SealLimits {
                        max_rows: ARCHIVE_ROWS,
                        max_bytes: ARCHIVE_BYTES,
                    },
                    through,
                )?
                .is_none();
            if finished {
                self.seal_through = None;
            }
        }
        if processed < PROCESS_BATCH as usize && self.seal_through.is_none() {
            self.try_compaction();
        }
        Ok(more_retention
            || more_error_retention
            || more_pruning
            || self.seal_through.is_some()
            || processed == PROCESS_BATCH as usize)
    }

    fn check_operational_alerts(&mut self) -> Result<(), WorkerError> {
        let Some(alerts) = &mut self.operational_alerts else {
            return Ok(());
        };
        let Some(now) = unix_millis() else {
            return Ok(());
        };
        let now = now as u64;
        let pressure = self
            .monitor
            .as_ref()
            .map(|monitor| monitor.pressure != QuotaPressure::Healthy);
        let pressure_change = pressure.filter(|value| Some(*value) != alerts.pressure);
        let (window, current) = (now / 60_000, alerts.failed_requests.load(Ordering::Relaxed));
        let failures = alerts.window.and_then(|(previous, count)| {
            (window > previous).then_some(current.saturating_sub(count))
        });
        let failures_active = failures
            .zip(alerts.failure_threshold)
            .map(|(failures, threshold)| failures >= threshold.get());
        if pressure_change.is_some() || failures_active.is_some() {
            let transaction = self
                .operational
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            for (kind, active) in [
                (
                    sqlite::OperationalAlertKind::StoragePressure,
                    pressure_change,
                ),
                (
                    sqlite::OperationalAlertKind::IngestionSecurityFailures,
                    failures_active,
                ),
            ] {
                if let Some(active) = active {
                    sqlite::observe_operational_alert(
                        &transaction,
                        &alerts.app_id,
                        kind,
                        active,
                        now,
                    )?;
                }
            }
            transaction.commit()?;
        }
        if pressure.is_some() {
            alerts.pressure = pressure;
        }
        if alerts.window.is_none() || failures.is_some() {
            alerts.window = Some((window, current));
        }
        Ok(())
    }

    fn check_heartbeats(&mut self) -> Result<(), WorkerError> {
        let Some((apps, policy)) = &self.heartbeat else {
            return Ok(());
        };
        if self
            .last_heartbeat_check
            .is_some_and(|last| last.elapsed() < Duration::from_secs(1))
        {
            return Ok(());
        }
        let Some(now) = unix_millis() else {
            return Ok(());
        };
        let transaction = self
            .operational
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut archived = transaction.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM service_archived_apps WHERE app_id = ?1)",
        )?;
        for app_id in apps {
            if archived.query_row([app_id], |row| row.get::<_, bool>(0))? {
                continue;
            }
            let pending: bool = transaction.query_row(
                "SELECT EXISTS(SELECT 1 FROM ingestion_journal
                 WHERE app_id = ?1 AND processed = 0 AND archive_file_id IS NULL)",
                [app_id],
                |row| row.get(0),
            )?;
            if !pending {
                sqlite::tick_heartbeat(&transaction, app_id, now as u64, *policy)?;
            }
        }
        drop(archived);
        transaction.commit()?;
        self.last_heartbeat_check = Some(Instant::now());
        Ok(())
    }

    fn try_compaction(&mut self) {
        if !self.compaction_enabled
            || self
                .monitor
                .as_ref()
                .is_some_and(|monitor| !monitor.can_compact)
            || self
                .last_compaction
                .is_some_and(|last| last.elapsed() < COMPACTION_INTERVAL)
        {
            return;
        }
        self.last_compaction = Some(Instant::now());
        if let Err(error) = self.journal.compact_next(
            &self.archive,
            SealLimits {
                max_rows: 32_768,
                max_bytes: COMPACTION_BYTES,
            },
        ) {
            eprintln!("telemetry archive compaction failed: {error}");
        }
    }

    fn apply_retention(&mut self) -> Result<bool, WorkerError> {
        if self
            .last_retention
            .is_some_and(|last| last.elapsed() < RETENTION_INTERVAL)
        {
            return Ok(false);
        }
        let Some(now) = unix_millis() else {
            return Ok(false);
        };
        let removed = self
            .journal
            .cleanup_retired_archives(&self.archive, now, CLEANUP_BATCH)?;
        let mut more = removed == CLEANUP_BATCH as usize;
        for policy in &self.archive_retention {
            let category_cutoffs = policy
                .category_ages
                .iter()
                .map(|(category, age)| (category.clone(), received_cutoff(now, *age)))
                .collect();
            let retired = self.journal.retire_app_archives(
                &policy.app_id,
                policy.default_age.map(|age| received_cutoff(now, age)),
                &category_cutoffs,
                now,
                RETIRE_BATCH,
            )?;
            more |= retired == RETIRE_BATCH as usize;
            for (category, quota) in &policy.category_quotas {
                let retired = self.journal.retire_archives_for_scoped_quota(
                    &policy.app_id,
                    Some(category),
                    *quota,
                    now,
                    RETIRE_BATCH,
                )?;
                more |= retired == RETIRE_BATCH as usize;
            }
            if let Some(quota) = policy.archive_quota {
                let retired = self.journal.retire_archives_for_scoped_quota(
                    &policy.app_id,
                    None,
                    quota,
                    now,
                    RETIRE_BATCH,
                )?;
                more |= retired == RETIRE_BATCH as usize;
            }
        }
        if !more {
            self.last_retention = Some(Instant::now());
        }
        Ok(more)
    }
    fn expire_errors(&mut self) -> Result<bool, WorkerError> {
        if self.error_retention.is_empty() {
            return Ok(false);
        }
        if self
            .last_error_retention
            .is_some_and(|last| last.elapsed() < RETENTION_INTERVAL)
        {
            return Ok(false);
        }
        let Some(now) = unix_millis() else {
            return Ok(false);
        };
        let mut more = false;
        for (app_id, age) in &self.error_retention {
            let cutoff = received_cutoff(now, *age).max(0) as u64;
            let transaction = self
                .operational
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let expired_notifications = sqlite::expire_notifications(
                &transaction,
                app_id,
                cutoff,
                now as u64,
                RETIRE_BATCH as usize,
            )?;
            let expired =
                sqlite::prune_expired_errors(&transaction, app_id, cutoff, RETIRE_BATCH as usize)?;
            transaction.commit()?;
            more |=
                expired == RETIRE_BATCH as usize || expired_notifications == RETIRE_BATCH as usize;
        }
        if !more {
            self.last_error_retention = Some(Instant::now());
        }
        Ok(more)
    }
}

struct OperationalAlerts {
    app_id: String,
    failure_threshold: Option<NonZeroU64>,
    failed_requests: Arc<std::sync::atomic::AtomicU64>,
    pressure: Option<bool>,
    window: Option<(u64, u64)>,
}

struct DiskMonitor {
    journal: PathBuf,
    rule: RetentionRule,
    reserve: u64,
    storage_open: Arc<AtomicBool>,
    last_check: Option<Instant>,
    pressure: QuotaPressure,
    reserve_available: bool,
    can_compact: bool,
}

impl DiskMonitor {
    /// Return quota excess only for a fresh disk sample. Once an on-disk
    /// cleanup receipt commits, a stale usage sample could over-retire files.
    fn check(&mut self, archive: &Path) -> Result<u64, WorkerError> {
        if self
            .last_check
            .is_some_and(|last| last.elapsed() < DISK_SAMPLE_INTERVAL)
        {
            return Ok(0);
        }
        let scan_limit = self.rule.quota_bytes.map(|_| disk::MAX_ARCHIVE_ENTRIES);
        let usage = match disk::measure(&self.journal, archive, scan_limit) {
            Ok(usage) => usage,
            Err(_) => {
                self.storage_open.store(false, Ordering::Relaxed);
                return Err(WorkerError::Storage);
            }
        };
        let pressure = usage.pressure(self.rule, self.reserve);
        if pressure != self.pressure {
            eprintln!("telemetry storage pressure: {pressure:?}");
        }
        self.pressure = pressure;
        let free = usage.journal_free_bytes.min(usage.archive_free_bytes);
        self.reserve_available = free > self.reserve;
        self.can_compact = pressure == QuotaPressure::Healthy
            && free.saturating_sub(self.reserve) >= 2 * COMPACTION_BYTES;
        self.storage_open
            .store(pressure != QuotaPressure::Throttle, Ordering::Relaxed);
        self.last_check = Some(Instant::now());
        Ok(self
            .rule
            .quota_bytes
            .map_or(0, |quota| usage.quota_eviction_excess(quota)))
    }
}

fn received_cutoff(now: i64, age: Duration) -> i64 {
    now.saturating_sub(age.as_millis().min(i64::MAX as u128) as i64)
}

pub fn unix_millis() -> Option<i64> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    i64::try_from(now.as_millis()).ok()
}

pub fn open_operational(path: &Path) -> rusqlite::Result<Connection> {
    let connection = Connection::open(path)?;
    connection.busy_timeout(Duration::from_secs(2))?;
    connection.pragma_update(None, "synchronous", "FULL")?;
    Ok(connection)
}

#[derive(Debug)]
pub enum WorkerError {
    State,
    Storage,
    Archive,
    InvalidPayload,
}

impl From<rusqlite::Error> for WorkerError {
    fn from(_: rusqlite::Error) -> Self {
        Self::State
    }
}

impl From<sqlite::StoreError> for WorkerError {
    fn from(_: sqlite::StoreError) -> Self {
        Self::State
    }
}

impl From<server_storage::JournalError> for WorkerError {
    fn from(_: server_storage::JournalError) -> Self {
        Self::State
    }
}

impl From<SealError> for WorkerError {
    fn from(error: SealError) -> Self {
        // The variant alone does not say which archive step failed.
        eprintln!("telemetry archive step failed: {error}");
        Self::Archive
    }
}

#[derive(Deserialize)]
struct NormalizedLog<'a> {
    event_type: &'a str,
    app_version: Option<&'a str>,
    platform: Option<&'a str>,
    occurred_at_unix_nano: u64,
    severity_number: u8,
    #[serde(borrow)]
    properties: LogProperties<'a>,
}

#[derive(Deserialize)]
struct LogProperties<'a> {
    code: Option<&'a str>,
    component: Option<&'a str>,
    grouping_key: Option<&'a str>,
    id: Option<&'a str>,
    result: Option<&'a str>,
}

fn process(
    transaction: &Transaction<'_>,
    row: &PendingRecord<'_>,
    burst_policy: Option<sqlite::BurstPolicy>,
    rules: Option<&crate::alert_policy::ApplicationRules>,
    heartbeat: bool,
) -> Result<(), WorkerError> {
    if row.signal == Signal::Traces {
        if let Some(policy) = rules.and_then(|rules| rules.span_threshold.as_ref()) {
            observe_span(transaction, row, policy)?;
        }
        return Ok(());
    }
    if row.signal != Signal::Logs {
        return Ok(());
    }
    let log: NormalizedLog<'_> =
        serde_json::from_str(row.payload).map_err(|_| WorkerError::InvalidPayload)?;
    if heartbeat && log.event_type == "lifecycle.checkpoint" {
        let received_at =
            u64::try_from(row.received_at_unix_ms).map_err(|_| WorkerError::InvalidPayload)?;
        sqlite::observe_heartbeat(transaction, row.app_id, row.sequence, received_at)?;
        return Ok(());
    }
    if let Some(rules) = rules.filter(|_| log.event_type == "action") {
        observe_action(transaction, row, &log, rules)?;
        return Ok(());
    }
    let ("error", Some(code)) = (log.event_type, log.properties.code) else {
        return Ok(());
    };
    let component = log.properties.component.unwrap_or("telemetry.legacy");
    let fingerprint = Fingerprint::v1(row.app_id, component, code, log.properties.grouping_key)
        .map_err(|_| WorkerError::InvalidPayload)?;
    let severity = match log.severity_number {
        17 => Severity::Error,
        21 => Severity::Critical,
        24 => Severity::Fatal,
        _ => return Err(WorkerError::InvalidPayload),
    };
    let received_at =
        u64::try_from(row.received_at_unix_ms).map_err(|_| WorkerError::InvalidPayload)?;
    let observation = match Observation::new(
        fingerprint,
        log.occurred_at_unix_nano / 1_000_000,
        received_at,
        severity,
    ) {
        Ok(observation) => observation,
        Err(DomainError::FutureTimestamp) => return Ok(()),
        Err(_) => return Err(WorkerError::InvalidPayload),
    };
    let dimensions = log
        .app_version
        .zip(log.platform)
        .and_then(|(release, platform)| sqlite::ErrorDimensions::new(release, platform).ok());
    sqlite::apply_observation_with_identity(
        transaction,
        row.app_id,
        row.sequence,
        observation,
        dimensions,
        burst_policy,
        sqlite::ErrorIdentity { code, component },
    )?;
    Ok(())
}

fn observe_action(
    transaction: &Transaction<'_>,
    row: &PendingRecord<'_>,
    log: &NormalizedLog<'_>,
    rules: &crate::alert_policy::ApplicationRules,
) -> Result<(), WorkerError> {
    if rules.failure_rate.is_none() && rules.release_regression.is_none() {
        return Ok(());
    }
    let Some(action) = log.properties.id else {
        return Ok(());
    };
    let Some((release, platform)) = log.app_version.zip(log.platform) else {
        return Ok(());
    };
    if sqlite::ErrorDimensions::new(release, platform).is_err() {
        return Ok(());
    }
    let result = match log.properties.result {
        Some("success") => sqlite::ActionOutcome::Success,
        Some("failure") => sqlite::ActionOutcome::Failure,
        Some("cancelled") => sqlite::ActionOutcome::Cancelled,
        _ => return Ok(()),
    };
    let received_at =
        u64::try_from(row.received_at_unix_ms).map_err(|_| WorkerError::InvalidPayload)?;
    sqlite::observe_action(
        transaction,
        row.app_id,
        row.sequence,
        received_at,
        sqlite::ActionObservation {
            action,
            platform,
            release,
            result,
        },
        rules.failure_rate.as_ref(),
        rules.release_regression.as_ref(),
    )?;
    Ok(())
}

#[derive(Deserialize)]
struct TracePayload<'a> {
    #[serde(borrow)]
    span: TraceSpan<'a>,
}

#[derive(Deserialize)]
struct TraceSpan<'a> {
    name: &'a str,
    start_time_unix_nano: u64,
    end_time_unix_nano: u64,
}

fn observe_span(
    transaction: &Transaction<'_>,
    row: &PendingRecord<'_>,
    policy: &sqlite::SpanThresholdPolicy,
) -> Result<(), WorkerError> {
    let trace: TracePayload<'_> =
        serde_json::from_str(row.payload).map_err(|_| WorkerError::InvalidPayload)?;
    let received_at =
        u64::try_from(row.received_at_unix_ms).map_err(|_| WorkerError::InvalidPayload)?;
    let duration_nanos = trace
        .span
        .end_time_unix_nano
        .checked_sub(trace.span.start_time_unix_nano)
        .ok_or(WorkerError::InvalidPayload)?;
    sqlite::observe_span(
        transaction,
        row.app_id,
        row.sequence,
        received_at,
        sqlite::SpanObservation {
            name: trace.span.name,
            duration_nanos,
        },
        policy,
    )?;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use server_storage::{JournalLimits, Record};
    use std::fs;
    use std::sync::atomic::AtomicU64;

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let root = std::env::temp_dir().join(format!(
                "telemetry-quota-worker-{}-{now}-{id}",
                std::process::id()
            ));
            fs::create_dir(&root).unwrap();
            fs::create_dir(root.join("archive")).unwrap();
            Self(root)
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn live_app_inherits_archive_error_and_heartbeat_policies_once() {
        let fixture = TestDirectory::new();
        let database = fixture.0.join("journal.sqlite");
        let limits = JournalLimits {
            max_rows: 16,
            max_bytes: 4096,
        };
        let journal = Journal::open(&database, limits).unwrap();
        let credentials =
            CredentialManager::open(&database, vec!["static.app".into()], vec![]).unwrap();
        let mut worker = Worker::new(journal, &database, fixture.0.join("archive")).unwrap();
        let age = Duration::from_secs(86_400);
        worker.set_heartbeat(
            vec!["static.app".into()],
            sqlite::HeartbeatPolicy::new(1_000).unwrap(),
        );
        worker.set_live_app_defaults(
            credentials.clone(),
            1,
            Some(ArchiveRetention {
                app_id: String::new(),
                default_age: Some(age),
                category_ages: BTreeMap::new(),
                archive_quota: None,
                category_quotas: BTreeMap::new(),
            }),
            Some(age),
        );
        let (token, hash) = crate::machine_auth::generate_token().unwrap();
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        let grant = crate::machine_auth::AdminApiKey::parse(&hash)
            .unwrap()
            .authorize(&headers)
            .unwrap();
        credentials
            .register_app(
                &grant,
                crate::apps::ManagedAppConfig {
                    id: "live.app".into(),
                    vocabulary: serde_json::json!({}),
                    requests_per_second: None,
                },
            )
            .unwrap();

        worker.refresh_live_apps();
        worker.live_apps.as_mut().unwrap().checked = None;
        worker.refresh_live_apps();
        assert_eq!(worker.archive_retention.len(), 1);
        assert_eq!(worker.archive_retention[0].app_id, "live.app");
        assert_eq!(worker.archive_retention[0].default_age, Some(age));
        assert_eq!(worker.error_retention, [("live.app".into(), age)]);
        assert_eq!(
            worker.heartbeat.as_ref().unwrap().0,
            ["static.app", "live.app"]
        );
    }

    #[test]
    fn scheduled_seal_leaves_rows_arriving_during_the_drain_for_the_next_window() {
        let fixture = TestDirectory::new();
        let database = fixture.0.join("journal.sqlite");
        let archive = fixture.0.join("archive");
        let limits = JournalLimits {
            max_rows: 16,
            max_bytes: 4096,
        };
        let mut observer = Journal::open(&database, limits).unwrap();
        let mut worker = Worker::new(
            Journal::open(&database, limits).unwrap(),
            &database,
            archive,
        )
        .unwrap();
        worker.tick().unwrap();
        assert!(worker.seal_through.is_none());

        let event = Record {
            payload: "{}",
            delivery_key: None,
        };
        observer.append("app", Signal::Traces, 1, &[event]).unwrap();
        observer
            .append("app", Signal::Metrics, 2, &[event])
            .unwrap();
        worker.last_seal = Instant::now() - SEAL_INTERVAL;
        worker.tick().unwrap();
        assert_eq!(worker.seal_through, Some(2));

        observer
            .append("app", Signal::Metrics, 3, &[event])
            .unwrap();
        worker.tick().unwrap();
        worker.tick().unwrap();
        assert!(worker.seal_through.is_none());
        assert_eq!(worker.pending, 1);
        let files = observer.archive_page("app", 0, i64::MAX, 10).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(files[1].row_count, 1);
        assert_eq!(files[1].max_received_at_unix_ms, 2);

        worker.last_seal = Instant::now() - SEAL_INTERVAL;
        worker.tick().unwrap();
        let files = observer.archive_page("app", 0, i64::MAX, 10).unwrap();
        assert_eq!(files.len(), 3);
        assert_eq!(files[2].max_received_at_unix_ms, 3);
    }

    #[test]
    fn quota_eviction_requires_opt_in_and_a_fresh_quota_excess_sample() {
        let fixture = TestDirectory::new();
        let database = fixture.0.join("journal.sqlite");
        let archive = fixture.0.join("archive");
        let limits = JournalLimits {
            max_rows: 4,
            max_bytes: 4096,
        };
        let mut observer = Journal::open(&database, limits).unwrap();
        observer
            .append(
                "app",
                Signal::Logs,
                1,
                &[Record {
                    payload: "{}",
                    delivery_key: None,
                }],
            )
            .unwrap();
        observer
            .process_pending(4, |_, _| Ok::<_, rusqlite::Error>(()))
            .unwrap();
        let sealed = observer
            .seal_next(
                &archive,
                SealLimits {
                    max_rows: 4,
                    max_bytes: 4096,
                },
            )
            .unwrap()
            .unwrap();
        let journal = Journal::open(&database, limits).unwrap();
        let mut worker = Worker::new(journal, &database, archive.clone()).unwrap();
        let ready = Arc::new(AtomicBool::new(true));

        worker.monitor_disk(database.clone(), NonZeroU64::new(1), 0, ready.clone());
        worker.tick().unwrap();
        assert!(!ready.load(Ordering::Relaxed));
        assert_eq!(observer.archive_revision("app").unwrap(), 0);
        worker.enable_quota_eviction(true);
        worker.tick().unwrap();
        assert_eq!(observer.archive_revision("app").unwrap(), 0);

        worker.monitor_disk(
            database.clone(),
            NonZeroU64::new(u64::MAX),
            u64::MAX,
            ready.clone(),
        );
        worker.tick().unwrap();
        assert!(!ready.load(Ordering::Relaxed));
        assert_eq!(observer.archive_revision("app").unwrap(), 0);

        worker.monitor_disk(database, NonZeroU64::new(1), 0, ready);
        worker.tick().unwrap();
        assert_eq!(observer.archive_revision("app").unwrap(), 1);
        assert_eq!(
            observer.archive_page("app", 0, sealed.id, 10).unwrap(),
            vec![]
        );
        assert!(archive.join(sealed.name).is_file());
    }
}
