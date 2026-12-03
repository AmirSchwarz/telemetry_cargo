use crate::{
    apps::{MAX_APPS, MAX_TOKENS_PER_SCOPE},
    auth::{generate_token, TokenDigest, TokenHash},
    worker::open_operational,
};
use axum::http::HeaderMap;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use server_admin::Session;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

// Account for both seeded roles and room for managed rotations across the fleet.
const MAX_ACTIVE: usize = MAX_APPS * (MAX_TOKENS_PER_SCOPE * 2 + 2);
const MAX_ACTIVE_PER_APP: usize = 256;
const PAGE_SIZE: usize = 50;

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS service_credentials (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        app_id TEXT NOT NULL,
        role TEXT NOT NULL CHECK (role IN ('ingestion', 'analysis')),
        digest BLOB NOT NULL UNIQUE CHECK (length(digest) = 32),
        managed INTEGER NOT NULL CHECK (managed IN (0, 1)),
        seed_present INTEGER NOT NULL CHECK (seed_present IN (0, 1)),
        revoked INTEGER NOT NULL DEFAULT 0 CHECK (revoked IN (0, 1)),
        CHECK (managed = 0 OR seed_present = 0)
    ) STRICT;
    CREATE INDEX IF NOT EXISTS service_credentials_active
    ON service_credentials(app_id, role)
    WHERE revoked = 0;
";

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum CredentialRole {
    Ingestion,
    Analysis,
}

impl CredentialRole {
    pub fn from_label(label: &str) -> Option<Self> {
        match label {
            "ingestion" => Some(Self::Ingestion),
            "analysis" => Some(Self::Analysis),
            _ => None,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Ingestion => "ingestion",
            Self::Analysis => "analysis",
        }
    }
}

pub struct CredentialSeed {
    pub app_id: String,
    pub role: CredentialRole,
    pub token: TokenHash,
}

#[derive(Debug)]
pub enum CredentialError {
    Busy,
    Store,
    InvalidConfiguration,
    DigestConflict,
    Capacity,
    UnknownApp,
    UnknownToken,
    Unauthenticated,
    InvalidCsrf,
}

impl fmt::Display for CredentialError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Busy => "credential store is busy",
            Self::Store => "credential store is unavailable",
            Self::InvalidConfiguration => "invalid credential configuration",
            Self::DigestConflict => "credential digest is already assigned",
            Self::Capacity => "maximum active credentials reached",
            Self::UnknownApp => "unknown application",
            Self::UnknownToken => "unknown credential",
            Self::Unauthenticated => "admin session expired",
            Self::InvalidCsrf => "invalid CSRF token",
        })
    }
}

impl std::error::Error for CredentialError {}

impl From<rusqlite::Error> for CredentialError {
    fn from(_: rusqlite::Error) -> Self {
        Self::Store
    }
}

#[derive(Clone)]
pub struct CredentialManager {
    shared: Arc<Store>,
}

struct Store {
    database: PathBuf,
    app_ids: BTreeSet<String>,
    live: RwLock<HashMap<TokenDigest, ActiveCredential>>,
    // A cached credential generation has one owner for this operational DB.
    _lock: File,
}

struct ActiveCredential {
    app_id: String,
    role: CredentialRole,
}

pub struct CredentialPage {
    pub records: Vec<CredentialInfo>,
    pub next_after: Option<i64>,
}

pub struct CredentialInfo {
    pub id: i64,
    pub app_id: String,
    pub role: CredentialRole,
    pub state: CredentialState,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum CredentialState {
    Active,
    Revoked,
    Inactive,
}

impl CredentialState {
    pub fn label(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Revoked => "revoked",
            Self::Inactive => "inactive",
        }
    }
}

pub struct IssuedCredential {
    pub id: i64,
    pub plaintext: String,
}

impl CredentialManager {
    pub fn open(
        path: impl AsRef<Path>,
        app_ids: Vec<String>,
        seeds: Vec<CredentialSeed>,
    ) -> Result<Self, CredentialError> {
        let database = path
            .as_ref()
            .canonicalize()
            .map_err(|_| CredentialError::Store)?;
        let lock = lock_database(&database)?;
        let mut connection = open_operational(&database)?;
        let count = app_ids.len();
        let app_ids: BTreeSet<_> = app_ids.into_iter().collect();
        if app_ids.len() != count
            || count == 0
            || count > MAX_APPS
            || seeds.len() > MAX_ACTIVE
            || app_ids
                .iter()
                .any(|app_id| telemetry_schema::validate_id(app_id).is_err())
        {
            return Err(CredentialError::InvalidConfiguration);
        }
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute_batch(SCHEMA)?;
        reconcile(&transaction, &app_ids, seeds)?;
        let live = snapshot(&transaction)?;
        transaction.commit()?;
        Ok(Self {
            shared: Arc::new(Store {
                database,
                app_ids,
                live: RwLock::new(live),
                _lock: lock,
            }),
        })
    }

    /// During credential replacement, fail transiently rather than using a
    /// cached digest whose revocation may already be committed.
    pub fn authorize(
        &self,
        role: CredentialRole,
        headers: &HeaderMap,
    ) -> Result<Option<String>, CredentialError> {
        let live = self
            .shared
            .live
            .try_read()
            .map_err(|_| CredentialError::Busy)?;
        let Some(digest) = TokenHash::presented_digest(headers) else {
            return Ok(None);
        };
        Ok(live
            .get(&digest)
            .filter(|entry| entry.role == role)
            .map(|entry| entry.app_id.clone()))
    }

    pub fn app_ids(&self) -> impl Iterator<Item = &str> {
        self.shared.app_ids.iter().map(String::as_str)
    }

    pub fn list(&self, after: i64) -> Result<CredentialPage, CredentialError> {
        let connection = open_operational(&self.shared.database)?;
        let mut statement = connection.prepare(
            "SELECT id, app_id, role, managed, seed_present, revoked
             FROM service_credentials WHERE id > ?1 ORDER BY id LIMIT ?2",
        )?;
        let rows = statement.query_map(params![after, PAGE_SIZE + 1], |row| {
            let role = row.get::<_, String>(2)?;
            let active = row.get::<_, bool>(3)? || row.get::<_, bool>(4)?;
            let state = match (row.get::<_, bool>(5)?, active) {
                (true, _) => CredentialState::Revoked,
                (false, true) => CredentialState::Active,
                (false, false) => CredentialState::Inactive,
            };
            Ok(CredentialInfo {
                id: row.get(0)?,
                app_id: row.get(1)?,
                role: CredentialRole::from_label(&role).ok_or(rusqlite::Error::InvalidQuery)?,
                state,
            })
        })?;
        let mut records: Vec<_> = rows.collect::<Result<_, _>>()?;
        let next_after = if records.len() > PAGE_SIZE {
            records.truncate(PAGE_SIZE);
            records.last().map(|record| record.id)
        } else {
            None
        };
        Ok(CredentialPage {
            records,
            next_after,
        })
    }

    pub fn issue(
        &self,
        session: &Session,
        csrf: &str,
        app_id: &str,
        role: CredentialRole,
    ) -> Result<IssuedCredential, CredentialError> {
        self.mutate(
            |transaction| validate_admin(session, csrf, transaction),
            |transaction| self.issue_in(transaction, app_id, role),
        )
    }

    pub fn revoke(&self, session: &Session, csrf: &str, id: i64) -> Result<(), CredentialError> {
        self.mutate(
            |transaction| validate_admin(session, csrf, transaction),
            |transaction| revoke_in(transaction, id),
        )
    }

    fn mutate<T>(
        &self,
        authorize: impl FnOnce(&Transaction<'_>) -> Result<(), CredentialError>,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T, CredentialError>,
    ) -> Result<T, CredentialError> {
        let mut live = self
            .shared
            .live
            .write()
            .map_err(|_| CredentialError::Store)?;
        let mut connection = open_operational(&self.shared.database)?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        authorize(&transaction)?;
        let result = operation(&transaction)?;
        let next = snapshot(&transaction)?;
        transaction.commit()?;
        *live = next;
        Ok(result)
    }

    fn issue_in(
        &self,
        transaction: &Transaction<'_>,
        app_id: &str,
        role: CredentialRole,
    ) -> Result<IssuedCredential, CredentialError> {
        if !self.shared.app_ids.contains(app_id) {
            return Err(CredentialError::UnknownApp);
        }
        let active: usize = transaction.query_row(
            "SELECT count(*) FROM service_credentials
             WHERE app_id = ?1 AND revoked = 0 AND (managed = 1 OR seed_present = 1)",
            [app_id],
            |row| row.get(0),
        )?;
        if active >= MAX_ACTIVE_PER_APP {
            return Err(CredentialError::Capacity);
        }
        let (plaintext, hex_digest) = generate_token().map_err(|_| CredentialError::Store)?;
        let token = TokenHash::parse(&hex_digest).ok_or(CredentialError::Store)?;
        transaction.execute(
            "INSERT INTO service_credentials (app_id, role, digest, managed, seed_present)
             VALUES (?1, ?2, ?3, 1, 0)",
            params![app_id, role.label(), token.digest()],
        )?;
        Ok(IssuedCredential {
            id: transaction.last_insert_rowid(),
            plaintext,
        })
    }
}

fn lock_database(database: &Path) -> Result<File, CredentialError> {
    let mut path = database.as_os_str().to_os_string();
    path.push(".credentials.lock");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(|_| CredentialError::Store)?;
    file.try_lock().map_err(|_| CredentialError::Busy)?;
    Ok(file)
}

fn reconcile(
    transaction: &Transaction<'_>,
    app_ids: &BTreeSet<String>,
    seeds: Vec<CredentialSeed>,
) -> Result<(), CredentialError> {
    transaction.execute(
        "UPDATE service_credentials SET seed_present = 0 WHERE seed_present = 1",
        [],
    )?;
    let mut find_apps = transaction.prepare(
        "SELECT DISTINCT app_id FROM service_credentials
         WHERE managed = 1 AND revoked = 0 LIMIT ?1",
    )?;
    let found = find_apps
        .query_map([MAX_APPS + 1], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    if found.len() > MAX_APPS {
        return Err(CredentialError::Capacity);
    }
    for app_id in found {
        if !app_ids.contains(&app_id) {
            transaction.execute(
                "UPDATE service_credentials SET revoked = 1 WHERE app_id = ?1 AND managed = 1 AND revoked = 0",
                [app_id],
            )?;
        }
    }
    let mut seen = HashSet::new();
    for seed in seeds {
        if !app_ids.contains(&seed.app_id) {
            return Err(CredentialError::UnknownApp);
        }
        let digest = seed.token.digest();
        if !seen.insert(digest) {
            return Err(CredentialError::DigestConflict);
        }
        let existing = transaction
            .query_row(
                "SELECT app_id, role, managed FROM service_credentials WHERE digest = ?1",
                [digest],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, bool>(2)?,
                    ))
                },
            )
            .optional()?;
        if existing.is_some_and(|(app, role, managed)| {
            app != seed.app_id || role != seed.role.label() || managed
        }) {
            return Err(CredentialError::DigestConflict);
        }
        transaction.execute(
            "INSERT INTO service_credentials (app_id, role, digest, managed, seed_present)
             VALUES (?1, ?2, ?3, 0, 1)
             ON CONFLICT(digest) DO UPDATE SET seed_present = 1",
            params![seed.app_id, seed.role.label(), digest],
        )?;
    }
    Ok(())
}

fn snapshot(
    connection: &Connection,
) -> Result<HashMap<TokenDigest, ActiveCredential>, CredentialError> {
    let mut statement = connection.prepare(
        "SELECT app_id, role, digest FROM service_credentials
         WHERE revoked = 0 AND (managed = 1 OR seed_present = 1)
         ORDER BY id LIMIT ?1",
    )?;
    let rows = statement.query_map([MAX_ACTIVE + 1], |row| {
        let role = row.get::<_, String>(1)?;
        Ok((
            row.get(2)?,
            ActiveCredential {
                app_id: row.get(0)?,
                role: CredentialRole::from_label(&role).ok_or(rusqlite::Error::InvalidQuery)?,
            },
        ))
    })?;
    let live: HashMap<_, _> = rows.collect::<Result<_, _>>()?;
    if live.len() > MAX_ACTIVE {
        return Err(CredentialError::Capacity);
    }
    Ok(live)
}

fn validate_admin(
    session: &Session,
    csrf: &str,
    transaction: &Transaction<'_>,
) -> Result<(), CredentialError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| CredentialError::Store)?;
    if !session
        .valid_in(transaction, now.as_secs())
        .map_err(|_| CredentialError::Store)?
    {
        return Err(CredentialError::Unauthenticated);
    }
    if !session.verify_csrf(csrf) {
        return Err(CredentialError::InvalidCsrf);
    }
    Ok(())
}

fn revoke_in(transaction: &Transaction<'_>, id: i64) -> Result<(), CredentialError> {
    if transaction.execute(
        "UPDATE service_credentials SET revoked = 1 WHERE id = ?1",
        [id],
    )? == 0
    {
        return Err(CredentialError::UnknownToken);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{header, HeaderValue};
    use std::fs;

    struct TemporaryDatabase(PathBuf);

    impl TemporaryDatabase {
        fn new() -> Self {
            let directory = std::env::temp_dir().join(format!(
                "telemetry-credential-test-{}",
                uuid::Uuid::new_v4(),
            ));
            fs::create_dir(&directory).unwrap();
            let path = directory.join("journal.sqlite");
            Connection::open(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TemporaryDatabase {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(self.0.parent().unwrap());
        }
    }

    fn header_for(plaintext: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {plaintext}")).unwrap(),
        );
        headers
    }

    fn seed(app_id: &str, role: CredentialRole, hex_digest: &str) -> CredentialSeed {
        CredentialSeed {
            app_id: app_id.to_owned(),
            role,
            token: TokenHash::parse(hex_digest).unwrap(),
        }
    }

    #[test]
    fn enforces_live_scope_and_never_uses_a_generation_mid_mutation() {
        let database = TemporaryDatabase::new();
        let (token, digest) = generate_token().unwrap();
        let manager = CredentialManager::open(
            &database.0,
            vec!["alpha".into(), "beta".into()],
            vec![seed("alpha", CredentialRole::Ingestion, &digest)],
        )
        .unwrap();
        assert_eq!(
            manager
                .authorize(CredentialRole::Ingestion, &header_for(&token))
                .unwrap()
                .as_deref(),
            Some("alpha"),
        );
        assert!(manager
            .authorize(CredentialRole::Analysis, &header_for(&token))
            .unwrap()
            .is_none());
        let observer = manager.clone();
        let managed = manager
            .mutate(
                |_| Ok(()),
                |tx| {
                    assert!(matches!(
                        observer.authorize(CredentialRole::Ingestion, &header_for(&token)),
                        Err(CredentialError::Busy)
                    ));
                    manager.issue_in(tx, "beta", CredentialRole::Analysis)
                },
            )
            .unwrap();
        assert_eq!(
            observer
                .authorize(CredentialRole::Analysis, &header_for(&managed.plaintext))
                .unwrap()
                .as_deref(),
            Some("beta"),
        );
        assert!(observer
            .authorize(CredentialRole::Ingestion, &header_for(&managed.plaintext))
            .unwrap()
            .is_none());
        assert!(matches!(
            CredentialManager::open(&database.0, vec!["alpha".into()], vec![]),
            Err(CredentialError::Busy),
        ));
        drop(observer);
        drop(manager);
        let reopened = CredentialManager::open(
            &database.0,
            vec!["alpha".into(), "beta".into()],
            vec![seed("alpha", CredentialRole::Ingestion, &digest)],
        )
        .unwrap();
        assert_eq!(
            reopened
                .authorize(CredentialRole::Analysis, &header_for(&managed.plaintext))
                .unwrap()
                .as_deref(),
            Some("beta"),
        );
        let manager = reopened;
        let observer = manager.clone();
        manager
            .mutate(|_| Ok(()), |tx| revoke_in(tx, managed.id))
            .unwrap();
        assert!(observer
            .authorize(CredentialRole::Analysis, &header_for(&managed.plaintext))
            .unwrap()
            .is_none());
    }

    #[test]
    fn authorizes_one_thousand_apps_without_conflating_credentials_or_roles() {
        let database = TemporaryDatabase::new();
        let app_ids: Vec<_> = (0..1_000).map(|index| format!("fleet.{index}")).collect();
        let mut seeds = Vec::new();
        let mut roles_and_tokens = Vec::new();
        for app_id in &app_ids {
            for role in [CredentialRole::Ingestion, CredentialRole::Analysis] {
                let (token, digest) = generate_token().unwrap();
                seeds.push(seed(app_id, role, &digest));
                roles_and_tokens.push((app_id.clone(), role, token));
            }
        }
        let manager = CredentialManager::open(&database.0, app_ids, seeds).unwrap();
        assert_eq!(manager.app_ids().count(), 1_000);
        for (app_id, role, token) in roles_and_tokens {
            let other_role = match role {
                CredentialRole::Ingestion => CredentialRole::Analysis,
                CredentialRole::Analysis => CredentialRole::Ingestion,
            };
            let headers = header_for(&token);
            assert_eq!(
                manager.authorize(role, &headers).unwrap().as_deref(),
                Some(app_id.as_str())
            );
            assert_eq!(manager.authorize(other_role, &headers).unwrap(), None);
        }
    }

    #[test]
    fn bounds_managed_issuance_without_rewriting_existing_credentials() {
        let database = TemporaryDatabase::new();
        let seeds = (0..MAX_ACTIVE_PER_APP)
            .map(|index| seed("alpha", CredentialRole::Ingestion, &format!("{index:064x}")))
            .collect();
        let manager =
            CredentialManager::open(&database.0, vec!["alpha".into(), "beta".into()], seeds)
                .unwrap();
        let issue = |app_id| {
            manager.mutate(
                |_| Ok(()),
                |tx| manager.issue_in(tx, app_id, CredentialRole::Analysis),
            )
        };
        assert!(matches!(issue("alpha"), Err(CredentialError::Capacity)));
        assert!(issue("beta").is_ok());
        assert_eq!(
            manager.shared.live.read().unwrap().len(),
            MAX_ACTIVE_PER_APP + 1
        );
    }

    #[test]
    fn reconciles_seed_changes_and_never_revives_a_tombstone_or_removed_app() {
        let database = TemporaryDatabase::new();
        let (seed_token, seed_digest) = generate_token().unwrap();
        let (removed_seed_token, removed_seed_digest) = generate_token().unwrap();
        let manager = CredentialManager::open(
            &database.0,
            vec!["alpha".into(), "beta".into()],
            vec![
                seed("alpha", CredentialRole::Ingestion, &seed_digest),
                seed("alpha", CredentialRole::Ingestion, &removed_seed_digest),
            ],
        )
        .unwrap();
        let first = manager.list(0).unwrap().records[0].id;
        manager
            .mutate(|_| Ok(()), |tx| revoke_in(tx, first))
            .unwrap();
        let managed = manager
            .mutate(
                |_| Ok(()),
                |tx| manager.issue_in(tx, "beta", CredentialRole::Analysis),
            )
            .unwrap();
        drop(manager);
        let manager = CredentialManager::open(
            &database.0,
            vec!["alpha".into()],
            vec![seed("alpha", CredentialRole::Ingestion, &seed_digest)],
        )
        .unwrap();
        assert!(manager
            .authorize(CredentialRole::Ingestion, &header_for(&seed_token))
            .unwrap()
            .is_none());
        assert!(manager
            .authorize(CredentialRole::Ingestion, &header_for(&removed_seed_token))
            .unwrap()
            .is_none());
        assert!(manager
            .authorize(CredentialRole::Analysis, &header_for(&managed.plaintext))
            .unwrap()
            .is_none());
        let records = manager.list(0).unwrap().records;
        assert!(records[0].state == CredentialState::Revoked);
        assert!(records[1].state == CredentialState::Inactive);
        assert!(records[2].state == CredentialState::Revoked);
        drop(manager);
        assert!(matches!(
            CredentialManager::open(
                &database.0,
                vec!["alpha".into(), "beta".into()],
                vec![seed("beta", CredentialRole::Analysis, &seed_digest)],
            ),
            Err(CredentialError::DigestConflict),
        ));
        let manager =
            CredentialManager::open(&database.0, vec!["alpha".into(), "beta".into()], vec![])
                .unwrap();
        assert!(manager
            .authorize(CredentialRole::Analysis, &header_for(&managed.plaintext))
            .unwrap()
            .is_none());
    }

    #[test]
    fn rolls_back_operations_rejected_by_same_transaction_authorization() {
        let database = TemporaryDatabase::new();
        let manager = CredentialManager::open(&database.0, vec!["alpha".into()], vec![]).unwrap();
        let result = manager.mutate(
            |_| Err(CredentialError::Unauthenticated),
            |transaction| manager.issue_in(transaction, "alpha", CredentialRole::Analysis),
        );
        assert!(matches!(result, Err(CredentialError::Unauthenticated)));
        assert!(manager.list(0).unwrap().records.is_empty());
    }
}
