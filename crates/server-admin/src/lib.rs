//! SQLite-backed administrator bootstrap, browser sessions, and basic admin pages.

mod browser;
mod credentials;
mod totp;

pub use browser::{routes, routes_with_landing};
pub use credentials::{bootstrap_generated, bootstrap_password, Session};
use credentials::{digest, verify_password, Secret};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;

const LOGIN_WINDOW_SECONDS: u64 = 60;
const LOGIN_ATTEMPTS: u32 = 5;
const SESSION_LIMIT: usize = 16;
const SESSION_TTL_SECONDS: u64 = 8 * 60 * 60;

#[derive(Clone)]
pub struct Admin(Arc<Inner>);

struct Inner {
    connection: Mutex<Connection>,
    operations: Arc<Semaphore>,
    passwords: Arc<Semaphore>,
    totp: Option<totp::Totp>,
}

#[derive(Debug)]
pub enum AdminError {
    Sqlite(rusqlite::Error),
    AlreadyBootstrapped,
    InvalidPassword,
    InvalidTotpSeed,
    Credentials,
    Clock,
    Busy,
    Unavailable,
}

impl fmt::Display for AdminError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(error) => write!(formatter, "admin database: {error}"),
            Self::AlreadyBootstrapped => formatter.write_str("admin already bootstrapped"),
            Self::InvalidPassword => formatter.write_str("password must be 12 to 1024 bytes"),
            Self::InvalidTotpSeed => {
                formatter.write_str("TOTP seed must be Base32 encoding of 16 to 64 bytes")
            }
            Self::Credentials => formatter.write_str("admin credential processing failed"),
            Self::Clock => formatter.write_str("admin server clock unavailable"),
            Self::Busy => formatter.write_str("admin busy"),
            Self::Unavailable => formatter.write_str("admin unavailable"),
        }
    }
}

impl std::error::Error for AdminError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlite(error) => Some(error),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for AdminError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

pub fn install(transaction: &Transaction<'_>) -> Result<(), AdminError> {
    transaction.execute_batch(include_str!("schema.sql"))?;
    Ok(())
}

impl Admin {
    /// Open an operational SQLite connection and install the admin tables.
    /// Call during startup outside the async request path.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, AdminError> {
        Self::open_with_totp(path, None)
    }

    /// Enable authenticator codes using an operator-supplied Base32 seed.
    /// The seed is retained in process memory for login verification.
    pub fn open_with_totp(path: impl AsRef<Path>, seed: Option<&str>) -> Result<Self, AdminError> {
        let totp = seed.map(totp::Totp::from_base32).transpose()?;
        Self::from_connection(Connection::open(path)?, totp)
    }

    fn from_connection(
        mut connection: Connection,
        totp: Option<totp::Totp>,
    ) -> Result<Self, AdminError> {
        connection.busy_timeout(Duration::from_secs(2))?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        install(&transaction)?;
        totp::configure(&transaction, totp.is_some())?;
        transaction.commit()?;
        Ok(Self(Arc::new(Inner {
            connection: Mutex::new(connection),
            operations: Arc::new(Semaphore::new(8)),
            passwords: Arc::new(Semaphore::new(1)),
            totp,
        })))
    }

    /// Check the admin cookie. Require `Session::verify_csrf` before applying
    /// any authenticated state-changing operation.
    pub async fn authenticate(
        &self,
        headers: &axum::http::HeaderMap,
    ) -> Result<Option<Session>, AdminError> {
        let Some(token) = browser::session_cookie(headers) else {
            return Ok(None);
        };
        let now = now_seconds()?;
        self.run(move |inner| {
            let session = Session::new(digest(&token), &token);
            let connection = inner
                .connection
                .lock()
                .map_err(|_| AdminError::Unavailable)?;
            let valid = session.valid_in(&connection, now)?;
            Ok(valid.then_some(session))
        })
        .await
    }

    fn requires_totp(&self) -> bool {
        self.0.totp.is_some()
    }

    async fn login(
        &self,
        password: String,
        code: Option<String>,
    ) -> Result<LoginResult, AdminError> {
        let permit = self
            .0
            .passwords
            .clone()
            .try_acquire_owned()
            .map_err(|_| AdminError::Busy)?;
        let now = now_seconds()?;
        self.run(move |inner| {
            let _permit = permit;
            // Reserve a persisted attempt before running the KDF. The
            // database connection is available while verification runs.
            let password_hash = {
                let mut connection = inner.connection.lock().map_err(|_| AdminError::Unavailable)?;
                let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let budget: Option<(u64, u32)> = tx
                    .query_row(
                        "SELECT window_start, attempts FROM admin_login_budget WHERE id = 1",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;
                let (window_start, attempts) = budget
                    .filter(|(start, _)| now.saturating_sub(*start) < LOGIN_WINDOW_SECONDS)
                    .unwrap_or((now, 0));
                if attempts >= LOGIN_ATTEMPTS {
                    let remaining = LOGIN_WINDOW_SECONDS - now.saturating_sub(window_start);
                    return Ok(LoginResult::Limited(remaining));
                }
                let hash = tx
                    .query_row("SELECT password_hash FROM admin_account WHERE id = 1", [], |row| {
                        row.get::<_, String>(0)
                    })
                    .optional()?;
                let Some(hash) = hash else {
                    return Err(AdminError::Unavailable);
                };
                tx.execute(
                    "INSERT INTO admin_login_budget VALUES (1, ?1, ?2)
                     ON CONFLICT (id) DO UPDATE SET
                         window_start = excluded.window_start, attempts = excluded.attempts",
                    params![window_start, attempts + 1],
                )?;
                tx.commit()?;
                hash
            };

            if !credentials::valid_password_length(&password)
                || !verify_password(&password, &password_hash)?
            {
                return Ok(LoginResult::Denied);
            }
            let now = now_seconds()?;
            let counter = if let Some(totp) = &inner.totp {
                let Some(counter) = code.as_deref().and_then(|code| totp.matching_counter(code, now)) else {
                    return Ok(LoginResult::Denied);
                };
                Some(counter)
            } else {
                None
            };
            let token = credentials::generate_secret()?;
            let mut connection = inner.connection.lock().map_err(|_| AdminError::Unavailable)?;
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if totp::enabled(&tx)? != inner.totp.is_some() {
                return Err(AdminError::Unavailable);
            }
            if let Some(counter) = counter {
                if !totp::consume(&tx, counter)? {
                    return Ok(LoginResult::Denied);
                }
            }
            tx.execute("DELETE FROM admin_sessions WHERE expires_at <= ?1", [now])?;
            tx.execute(
                "DELETE FROM admin_sessions WHERE token_hash IN (
                     SELECT token_hash FROM admin_sessions
                     ORDER BY created_at DESC, token_hash
                     LIMIT -1 OFFSET ?1
                 )",
                [SESSION_LIMIT - 1],
            )?;
            tx.execute(
                "INSERT INTO admin_sessions (token_hash, created_at, expires_at) VALUES (?1, ?2, ?3)",
                params![digest(&token), now, now + SESSION_TTL_SECONDS],
            )?;
            tx.execute("DELETE FROM admin_login_budget", [])?;
            tx.commit()?;
            Ok(LoginResult::Authorized(token))
        })
        .await
    }

    async fn logout(&self, session: Session) -> Result<(), AdminError> {
        self.run(move |inner| {
            let connection = inner
                .connection
                .lock()
                .map_err(|_| AdminError::Unavailable)?;
            connection.execute(
                "DELETE FROM admin_sessions WHERE token_hash = ?1",
                [session.token_hash],
            )?;
            Ok(())
        })
        .await
    }

    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Inner) -> Result<T, AdminError> + Send + 'static,
    ) -> Result<T, AdminError> {
        let permit = self
            .0
            .operations
            .clone()
            .try_acquire_owned()
            .map_err(|_| AdminError::Busy)?;
        let inner = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            work(&inner)
        })
        .await
        .map_err(|_| AdminError::Unavailable)?
    }
}

enum LoginResult {
    Authorized(Secret),
    Denied,
    Limited(u64),
}

fn now_seconds() -> Result<u64, AdminError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|_| AdminError::Clock)
}

#[cfg(test)]
mod tests;
