use std::cmp::Ordering;
use std::time::{Duration, Instant};

use super::{Config, Error, RemoteSettings};

#[derive(Default)]
pub(super) struct RemoteSettingsState {
    latest: Option<AppliedSettings>,
}

struct AppliedSettings {
    settings: RemoteSettings,
    // Preserve the revision after expiration, but never reactivate that revision
    // after either clock has showed it expired.
    deadline: Option<Instant>,
}

impl RemoteSettingsState {
    pub(super) fn apply(
        &mut self,
        settings: RemoteSettings,
        local: &Config,
        now: Instant,
        wall_ms: u64,
    ) -> Result<(), Error> {
        settings
            .validate(&local.app_id, wall_ms)
            .map_err(|error| Error::InvalidInput(error.0))?;
        if settings.batch_size > local.batch_size
            || settings.upload_interval_ms < local.flush_interval_ms
        {
            return Err(Error::InvalidInput(
                "remote settings exceed local workload limits",
            ));
        }
        self.expire(now, wall_ms);
        if let Some(previous) = &self.latest {
            match settings.revision.cmp(&previous.settings.revision) {
                Ordering::Less => {
                    return Err(Error::InvalidInput("remote settings revision is stale"))
                }
                Ordering::Equal => {
                    return if settings == previous.settings && previous.deadline.is_some() {
                        Ok(())
                    } else {
                        Err(Error::InvalidInput(
                            "remote settings revision cannot be replayed",
                        ))
                    };
                }
                Ordering::Greater => {}
            }
        }
        let ttl = Duration::from_millis(settings.expires_at_unix_ms - wall_ms);
        let deadline = now
            .checked_add(ttl)
            .ok_or(Error::InvalidInput("invalid remote settings expiry"))?;
        self.latest = Some(AppliedSettings {
            settings,
            deadline: Some(deadline),
        });
        Ok(())
    }

    pub(super) fn expire(&mut self, now: Instant, wall_ms: u64) {
        if let Some(policy) = &mut self.latest {
            if policy.deadline.is_some_and(|deadline| {
                now >= deadline || wall_ms >= policy.settings.expires_at_unix_ms
            }) {
                policy.deadline = None;
            }
        }
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.latest.as_ref()?.deadline
    }

    pub(super) fn active(&self) -> Option<&RemoteSettings> {
        let policy = self.latest.as_ref()?;
        policy.deadline.map(|_| &policy.settings)
    }
}
