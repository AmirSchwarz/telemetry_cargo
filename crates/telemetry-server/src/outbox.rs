use crate::notify::{AlertKind, Delivery, Ntfy};
use crate::worker::open_operational;
use rusqlite::{Connection, TransactionBehavior};
use server_errors::sqlite::{self, Notification, NotificationCooldown, NotificationRule};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const LEASE_MS: u64 = 30_000;

#[derive(Clone, Copy)]
pub struct QuietHours {
    start: u64,
    end: u64,
}

impl QuietHours {
    pub fn parse(input: &str) -> Option<Self> {
        let (start, end) = input.split_once('-')?;
        let (start, end) = (start.parse::<u64>().ok()?, end.parse::<u64>().ok()?);
        (start < 24 && end < 24 && start != end).then_some(Self { start, end })
    }

    fn includes(self, timestamp_ms: u64) -> bool {
        let hour = timestamp_ms / 3_600_000 % 24;
        if self.start < self.end {
            (self.start..self.end).contains(&hour)
        } else {
            hour >= self.start || hour < self.end
        }
    }
}

pub async fn run(
    database: PathBuf,
    transport: Ntfy,
    quiet: Option<QuietHours>,
    cooldown: Option<NotificationCooldown>,
) {
    loop {
        if let Some(hours) = quiet {
            if crate::worker::unix_millis().is_none_or(|now| hours.includes(now as u64)) {
                tokio::time::sleep(Duration::from_secs(30)).await;
                continue;
            }
        }
        let path = database.clone();
        let claimed = tokio::task::spawn_blocking(move || {
            transact(&path, |connection, timestamp| {
                if quiet.is_some_and(|hours| hours.includes(timestamp)) {
                    return Ok(None);
                }
                match cooldown {
                    Some(cooldown) => sqlite::claim_notification_with_cooldown(
                        connection, timestamp, LEASE_MS, cooldown,
                    ),
                    None => sqlite::claim_notification(connection, timestamp, LEASE_MS),
                }
            })
        })
        .await;
        match claimed {
            Ok(Ok(Some(notification))) => {
                let delivery = transport
                    .deliver_outbox(
                        &notification.idempotency_key(),
                        kind(&notification),
                        notification.grouped_count(),
                    )
                    .await;
                let path = database.clone();
                let recorded = tokio::task::spawn_blocking(move || {
                    transact(&path, |transaction, timestamp| match delivery {
                        Delivery::Delivered => {
                            sqlite::complete_notification(transaction, &notification, timestamp)
                        }
                        Delivery::RetryAfter(delay) => sqlite::retry_notification(
                            transaction,
                            &notification,
                            timestamp,
                            delay.as_millis() as u64,
                        ),
                        Delivery::PermanentFailure => {
                            sqlite::fail_notification(transaction, &notification, timestamp)
                        }
                    })
                })
                .await;
                if !matches!(recorded, Ok(Ok(true))) {
                    eprintln!("notification delivery receipt could not be recorded");
                }
            }
            Ok(Ok(None)) => tokio::time::sleep(Duration::from_secs(2)).await,
            _ => {
                eprintln!("notification outbox unavailable; retrying");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

fn transact<T>(
    path: &std::path::Path,
    task: impl FnOnce(&rusqlite::Transaction<'_>, u64) -> Result<T, sqlite::StoreError>,
) -> Result<T, sqlite::StoreError> {
    let mut connection: Connection = open_operational(path)?;
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_millis() as u64);
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let output = task(&transaction, timestamp)?;
    transaction.commit()?;
    Ok(output)
}

fn kind(notification: &Notification) -> AlertKind {
    match notification.rule() {
        NotificationRule::New => AlertKind::NewError,
        NotificationRule::Returning => AlertKind::ReturningError,
        NotificationRule::SeverityEscalation => AlertKind::SeverityEscalation,
        NotificationRule::Fatal => AlertKind::Fatal,
        NotificationRule::CountBurst => AlertKind::CountBurst,
        NotificationRule::FailureRate => AlertKind::FailureRate,
        NotificationRule::ReleaseRegression => AlertKind::ReleaseRegression,
        NotificationRule::PerformanceThreshold => AlertKind::PerformanceThreshold,
        NotificationRule::MissingHeartbeat => AlertKind::MissingHeartbeat,
        NotificationRule::StoragePressure => AlertKind::StoragePressure,
        NotificationRule::IngestionSecurityFailures => AlertKind::IngestionSecurityFailures,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quiet_hours_handle_midnight_and_exclude_the_end_boundary() {
        let quiet = QuietHours::parse("22-07").unwrap();
        assert!(quiet.includes(23 * 3_600_000));
        assert!(quiet.includes((24 + 6) * 3_600_000));
        assert!(!quiet.includes(7 * 3_600_000));
        assert!(!quiet.includes(12 * 3_600_000));
        assert!(QuietHours::parse("24-01").is_none());
        assert!(QuietHours::parse("03-03").is_none());
    }
}
