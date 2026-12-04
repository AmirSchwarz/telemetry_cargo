mod admin_api;
mod admin_apps;
mod admin_errors;
mod admin_events;
mod admin_ui;
mod admin_views;
mod alert_policy;
mod apps;
mod auth;
mod credentials;
mod disk;
mod ingest;
mod ingest_writer;
mod machine_auth;
mod notify;
mod outbox;
mod read_api;
mod remote_config;
mod source;
mod token_admin;
mod worker;

use crate::credentials::{CredentialManager, CredentialRole, CredentialSeed};
use crate::ingest::Ingest;
use crate::source::SourceOffer;
use axum::{extract::Request, middleware, middleware::Next, routing::get, Router};
use server_storage::{Journal, JournalLimits};
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{atomic::AtomicBool, Arc};
use std::{env, fs, io};
use tokio::{net::TcpListener, task::JoinSet};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    match env::args().nth(1).as_deref() {
        Some("generate-ingestion-token" | "generate-analysis-token") => {
            let (token, digest) = auth::generate_token()?;
            println!("token={token}\nhash={digest}");
            Ok(())
        }
        Some("generate-admin-api-token") => {
            let (token, digest) = machine_auth::generate_token()?;
            println!("token={token}\nhash={digest}");
            Ok(())
        }
        Some("healthcheck") => healthcheck(),
        Some("bootstrap-admin") => bootstrap_admin(),
        None => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(serve()),
        Some(_) => Err(
            "expected no arguments, a token-generation command, bootstrap-admin, or healthcheck"
                .into(),
        ),
    }
}

fn bind_address() -> Result<SocketAddr, Box<dyn std::error::Error>> {
    Ok(configured_bind("TELEMETRY_BIND")?.unwrap_or_else(|| loopback(4318)))
}

fn configured_bind(variable: &str) -> Result<Option<SocketAddr>, Box<dyn std::error::Error>> {
    let bind = match env::var(variable) {
        Ok(bind) => bind,
        Err(env::VarError::NotPresent) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let bind: SocketAddr = bind.parse().map_err(|error| {
        io::Error::other(format!("{variable}: invalid socket address ({error})"))
    })?;
    if !bind.ip().is_loopback() {
        return Err(io::Error::other(format!(
            "{variable} must be loopback; terminate TLS at a local proxy"
        ))
        .into());
    }
    Ok(Some(bind))
}

fn loopback(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

fn secondary_addresses(
    ingestion: SocketAddr,
    analysis: Option<SocketAddr>,
    admin: Option<SocketAddr>,
) -> io::Result<Option<(SocketAddr, SocketAddr)>> {
    if analysis.is_none() && admin.is_none() {
        return Ok(None);
    }
    let analysis = analysis.unwrap_or_else(|| loopback(4319));
    let admin = admin.unwrap_or_else(|| loopback(4320));
    let mut ports = [ingestion.port(), analysis.port(), admin.port()];
    ports.sort_unstable();
    if ports[0] == 0 || ports[0] == ports[1] || ports[1] == ports[2] {
        return Err(io::Error::other(
            "TELEMETRY_BIND, TELEMETRY_ANALYSIS_BIND and TELEMETRY_ADMIN_BIND must use distinct nonzero ports in split mode",
        ));
    }
    Ok(Some((analysis, admin)))
}

async fn bind_listener(variable: &str, address: SocketAddr) -> io::Result<TcpListener> {
    TcpListener::bind(address)
        .await
        .map_err(|error| io::Error::new(error.kind(), format!("{variable}: {address}: {error}")))
}

fn healthcheck() -> Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(2))
        .build()?;
    let status = client
        .get(format!("http://{}/health/ready", bind_address()?))
        .send()?
        .status();
    if status != reqwest::StatusCode::OK {
        return Err("server is not ready".into());
    }
    Ok(())
}

fn bootstrap_admin() -> Result<(), Box<dyn std::error::Error>> {
    let path = journal_path()?;
    check_state_directory(&path)?;
    let _journal = Journal::open(&path, journal_limits())?;
    let mut connection = worker::open_operational(&path)?;
    let transaction =
        connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    server_admin::install(&transaction)?;
    let password = server_admin::bootstrap_generated(&transaction)?;
    transaction.commit()?;
    println!("{password}");
    Ok(())
}

fn journal_path() -> io::Result<PathBuf> {
    env::var_os("TELEMETRY_JOURNAL_PATH")
        .map(PathBuf::from)
        .ok_or_else(|| io::Error::other("missing journal path"))
}

fn journal_limits() -> JournalLimits {
    JournalLimits {
        max_rows: 250_000,
        max_bytes: 256 * 1024 * 1024,
    }
}

fn optional_limit(
    variable: &str,
) -> Result<Option<std::num::NonZeroU64>, Box<dyn std::error::Error>> {
    match env::var(variable) {
        Ok(value) => Ok(Some(value.parse()?)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn retention_age(days: std::num::NonZeroU64) -> io::Result<std::time::Duration> {
    let days = days.get();
    if days > 36_500 {
        return Err(io::Error::other("retention age must be at most 36500 days"));
    }
    Ok(std::time::Duration::from_secs(days * 86_400))
}

fn configured_age(
    variable: &str,
) -> Result<Option<std::time::Duration>, Box<dyn std::error::Error>> {
    Ok(optional_limit(variable)?.map(retention_age).transpose()?)
}

#[derive(Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ArchiveAges {
    app_days: Option<std::num::NonZeroU64>,
    category_days: std::collections::BTreeMap<telemetry_schema::Category, std::num::NonZeroU64>,
    fingerprint_days: Option<std::num::NonZeroU64>,
    archive_quota_bytes: Option<std::num::NonZeroU64>,
    category_quota_bytes:
        std::collections::BTreeMap<telemetry_schema::Category, std::num::NonZeroU64>,
}

#[derive(Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RetentionConfiguration {
    app_days: Option<std::num::NonZeroU64>,
    category_days: std::collections::BTreeMap<telemetry_schema::Category, std::num::NonZeroU64>,
    apps: std::collections::BTreeMap<String, ArchiveAges>,
}

fn archive_retention(
    configuration: &RetentionConfiguration,
    app_id: &str,
    global_age: Option<std::time::Duration>,
) -> Result<Option<worker::ArchiveRetention>, Box<dyn std::error::Error>> {
    let app = configuration.apps.get(app_id);
    let default_age = app
        .and_then(|options| options.app_days)
        .or(configuration.app_days)
        .map(retention_age)
        .transpose()?
        .or(global_age);
    let mut category_ages = std::collections::BTreeMap::new();
    for (category, days) in configuration
        .category_days
        .iter()
        .chain(app.iter().flat_map(|options| &options.category_days))
    {
        let name = serde_json::to_value(category)?
            .as_str()
            .ok_or("category name must be a string")?
            .to_owned();
        category_ages.insert(name, retention_age(*days)?);
    }
    let archive_quota = app.and_then(|options| options.archive_quota_bytes);
    let mut category_quotas = std::collections::BTreeMap::new();
    for (category, bytes) in app.iter().flat_map(|options| &options.category_quota_bytes) {
        let name = serde_json::to_value(category)?
            .as_str()
            .ok_or("category name must be a string")?
            .to_owned();
        category_quotas.insert(name, *bytes);
    }
    Ok((default_age.is_some()
        || !category_ages.is_empty()
        || archive_quota.is_some()
        || !category_quotas.is_empty())
    .then(|| worker::ArchiveRetention {
        app_id: app_id.to_owned(),
        default_age,
        category_ages,
        archive_quota,
        category_quotas,
    }))
}

async fn serve() -> Result<(), Box<dyn std::error::Error>> {
    let ingestion_address = bind_address()?;
    let secondary_addresses = secondary_addresses(
        ingestion_address,
        configured_bind("TELEMETRY_ANALYSIS_BIND")?,
        configured_bind("TELEMETRY_ADMIN_BIND")?,
    )?;
    let api_key = env::var_os("TELEMETRY_ADMIN_API_HASH_FILE")
        .map(|_| {
            let hash = read_config_file("TELEMETRY_ADMIN_API_HASH_FILE", 128)?;
            machine_auth::AdminApiKey::parse(hash.trim())
                .ok_or_else(|| io::Error::other("invalid admin API credential hash"))
        })
        .transpose()?;
    let mut applications = if env::var_os("TELEMETRY_APPS_FILE").is_some()
        || env::var_os("TELEMETRY_APP_ID").is_some()
    {
        apps::load()?
    } else {
        Vec::new()
    };
    let journal_path = journal_path()?;
    check_state_directory(&journal_path)?;
    let limits = journal_limits();
    let archive_path = PathBuf::from(
        env::var_os("TELEMETRY_ARCHIVE_DIRECTORY").ok_or("missing archive directory")?,
    );
    let archive_path = archive_path.canonicalize()?;
    check_private_directory(&archive_path)?;
    let journal = Journal::open(&journal_path, limits)?;
    applications.extend(CredentialManager::load_managed(&journal_path)?);
    let browser_admin_enabled =
        env::var_os("TELEMETRY_ENABLE_ADMIN").as_deref() == Some(std::ffi::OsStr::new("1"));
    let live_provisioning = browser_admin_enabled || api_key.is_some();
    if applications.is_empty() && !live_provisioning {
        return Err("configure an application or enable browser or REST administration".into());
    }
    let mut ingestion = Vec::new();
    let mut seeds = Vec::new();
    let mut app_ids = Vec::new();
    for application in applications {
        app_ids.push(application.id.clone());
        for (role, tokens) in [
            (CredentialRole::Ingestion, application.ingestion),
            (CredentialRole::Analysis, application.analysis),
        ] {
            seeds.extend(tokens.into_iter().map(|token| CredentialSeed {
                app_id: application.id.clone(),
                role,
                token,
            }));
        }
        ingestion.push(
            ingest::IngestApp::new(application.id, application.policy)
                .with_request_rate(application.requests_per_second),
        );
    }
    let remote_settings = remote_config::load(&app_ids)?;
    let alert_policies = alert_policy::load(&app_ids)?;
    let source = SourceOffer::new(
        &env::var("TELEMETRY_SOURCE_URL")?,
        &env::var("TELEMETRY_SOURCE_REVISION")?,
    )?;
    journal.bind_archive_directory(&archive_path)?;
    let mut worker = worker::Worker::new(
        Journal::open(&journal_path, limits)?,
        &journal_path,
        archive_path.clone(),
    )?;
    worker.set_fleet_size(app_ids.len());
    worker.set_alert_policies(alert_policies);
    let storage_open = Arc::new(AtomicBool::new(true));
    let quota = optional_limit("TELEMETRY_DISK_QUOTA_BYTES")?;
    let reserve = optional_limit("TELEMETRY_DISK_RESERVE_BYTES")?
        .map_or(128 * 1024 * 1024, std::num::NonZeroU64::get);
    worker.monitor_disk(journal_path.clone(), quota, reserve, storage_open.clone());
    let retention_config: RetentionConfiguration =
        if env::var_os("TELEMETRY_ARCHIVE_RETENTION_FILE").is_some() {
            serde_json::from_str(&read_config_file(
                "TELEMETRY_ARCHIVE_RETENTION_FILE",
                2 * 1024 * 1024,
            )?)?
        } else {
            RetentionConfiguration::default()
        };
    if retention_config.apps.keys().any(|id| !app_ids.contains(id)) {
        return Err("retention policy references an unknown application".into());
    }
    let global_archive_age = configured_age("TELEMETRY_ARCHIVE_RETENTION_DAYS")?;
    let global_fingerprint_age = configured_age("TELEMETRY_ERROR_RETENTION_DAYS")?;
    let mut retention = Vec::new();
    for app_id in &app_ids {
        retention.extend(archive_retention(
            &retention_config,
            app_id,
            global_archive_age,
        )?);
        let fingerprint_age = retention_config
            .apps
            .get(app_id)
            .and_then(|options| options.fingerprint_days)
            .map(retention_age)
            .transpose()?
            .or(global_fingerprint_age);
        if let Some(age) = fingerprint_age {
            worker.set_error_retention(app_id.clone(), age);
        }
    }
    let quota_eviction = env::var_os("TELEMETRY_ENABLE_QUOTA_EVICTION").as_deref()
        == Some(std::ffi::OsStr::new("1"));
    if quota_eviction && quota.is_none() {
        return Err("quota eviction requires TELEMETRY_DISK_QUOTA_BYTES".into());
    }
    worker.enable_quota_eviction(quota_eviction);
    let inherited_archive = if live_provisioning {
        archive_retention(&retention_config, "", global_archive_age)?
    } else {
        None
    };
    let retention_enabled = !retention.is_empty() || inherited_archive.is_some() || quota_eviction;
    worker.set_archive_retention(retention);
    let compaction_enabled =
        env::var_os("TELEMETRY_ENABLE_COMPACTION").as_deref() == Some(std::ffi::OsStr::new("1"));
    worker.enable_compaction(compaction_enabled);
    if let Some(threshold) = optional_limit("TELEMETRY_ERROR_BURST_THRESHOLD")? {
        let window_ms = optional_limit("TELEMETRY_ERROR_BURST_WINDOW_MS")?
            .map_or(60_000, std::num::NonZeroU64::get);
        worker.set_burst_policy(Some(server_errors::sqlite::BurstPolicy::new(
            window_ms,
            u32::try_from(threshold.get())?,
        )?));
    }
    let failure_threshold = optional_limit("TELEMETRY_INGESTION_ALERTS_PER_MINUTE")?;
    let failed_requests = match env::var("TELEMETRY_OPERATIONAL_ALERT_APP") {
        Ok(app_id) if app_ids.contains(&app_id) => {
            let counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
            worker.set_operational_alerts(app_id, failure_threshold, counter.clone());
            failure_threshold.map(|_| counter)
        }
        Err(env::VarError::NotPresent) if failure_threshold.is_none() => None,
        Err(env::VarError::NotPresent) => {
            return Err("ingestion alert threshold requires TELEMETRY_OPERATIONAL_ALERT_APP".into())
        }
        Ok(_) => return Err("operational alert app is not configured".into()),
        Err(error) => return Err(error.into()),
    };
    let listener = bind_listener("TELEMETRY_BIND", ingestion_address).await?;
    let credentials = CredentialManager::open(&journal_path, app_ids.clone(), seeds)?;
    if let Some(timeout) = optional_limit("TELEMETRY_HEARTBEAT_TIMEOUT_MS")? {
        worker.set_heartbeat(
            credentials.app_ids()?,
            server_errors::sqlite::HeartbeatPolicy::new(timeout.get())?,
        );
    }
    if live_provisioning {
        worker.set_live_app_defaults(
            credentials.clone(),
            app_ids.len(),
            inherited_archive,
            global_fingerprint_age,
        );
    }
    let read_api = read_api::ReadApi::new(
        credentials.clone(),
        Journal::open(&journal_path, limits)?,
        archive_path.clone(),
        journal_path.clone(),
        retention_enabled || compaction_enabled,
    )
    .with_remote_settings(remote_settings);
    let mut admin = if browser_admin_enabled {
        let totp = env::var_os("TELEMETRY_ADMIN_TOTP_FILE")
            .map(|_| read_config_file("TELEMETRY_ADMIN_TOTP_FILE", 256))
            .transpose()?;
        let admin = server_admin::Admin::open_with_totp(&journal_path, totp.as_deref())?;
        Some(
            server_admin::routes_with_landing(admin.clone(), Some("/admin/applications"))
                .merge(admin_ui::routes())
                .merge(admin_apps::routes(
                    admin.clone(),
                    journal_path.clone(),
                    credentials.clone(),
                ))
                .merge(admin_events::routes(
                    admin.clone(),
                    journal_path.clone(),
                    archive_path.clone(),
                    credentials.clone(),
                ))
                .merge(admin_errors::routes(
                    admin.clone(),
                    journal_path.clone(),
                    archive_path,
                    credentials.clone(),
                ))
                .merge(admin_views::routes(
                    admin.clone(),
                    journal_path.clone(),
                    credentials.clone(),
                ))
                .merge(token_admin::routes(admin, credentials.clone())),
        )
    } else {
        None
    };
    if let Some(key) = api_key {
        admin = Some(
            admin
                .unwrap_or_default()
                .merge(admin_api::routes(key, credentials.clone())),
        );
    }
    let secondary_listeners = if let Some((analysis, admin_address)) = secondary_addresses {
        let analysis = bind_listener("TELEMETRY_ANALYSIS_BIND", analysis).await?;
        let admin_listener = if admin.is_some() {
            Some(bind_listener("TELEMETRY_ADMIN_BIND", admin_address).await?)
        } else {
            None
        };
        Some((analysis, admin_listener))
    } else {
        None
    };
    let quiet = match env::var("TELEMETRY_NTFY_QUIET_UTC") {
        Ok(value) => Some(
            outbox::QuietHours::parse(&value)
                .ok_or("quiet hours must be distinct UTC hours, e.g. 22-07")?,
        ),
        Err(env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let cooldown = optional_limit("TELEMETRY_NTFY_COOLDOWN_SECONDS")?
        .map(|seconds| {
            server_errors::sqlite::NotificationCooldown::new(seconds.get().saturating_mul(1_000))
        })
        .transpose()?;
    let notifications = match env::var("TELEMETRY_NTFY_ORIGIN") {
        Ok(origin) => {
            let topic = env::var("TELEMETRY_NTFY_TOPIC")?;
            let auth = env::var_os("TELEMETRY_NTFY_TOKEN_FILE")
                .map(|_| read_config_file("TELEMETRY_NTFY_TOKEN_FILE", 1024))
                .transpose()?;
            let transport = notify::Ntfy::new(&origin, &topic, auth.as_deref().map(str::trim))?;
            Some(transport)
        }
        Err(env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    worker
        .tick()
        .map_err(|error| io::Error::other(format!("archive startup failed: {error:?}")))?;
    let notifications = notifications
        .map(|transport| tokio::spawn(outbox::run(journal_path, transport, quiet, cooldown)));
    let processing_ready = Arc::new(AtomicBool::new(true));
    let background = tokio::spawn(worker.run(processing_ready.clone()));
    let ingest = Ingest::new(
        ingestion,
        credentials,
        journal,
        processing_ready,
        storage_open,
    )
    .with_failed_requests(failed_requests);
    let mut endpoints = Vec::new();
    if let Some((analysis_listener, admin_listener)) = secondary_listeners {
        endpoints.push((
            listener,
            with_source(ingest::routes(ingest), source.clone()),
        ));
        endpoints.push((
            analysis_listener,
            with_source(read_api::routes(read_api), source.clone()),
        ));
        if let Some((admin_listener, routes)) = admin_listener.zip(admin) {
            endpoints.push((admin_listener, with_source(routes, source)));
        }
    } else {
        endpoints.push((listener, app(ingest, source, Some(read_api), admin)));
    }
    let mut listeners = JoinSet::new();
    for (listener, router) in endpoints {
        listeners.spawn(async move { axum::serve(listener, router).await });
    }
    let result = listeners
        .join_next()
        .await
        .expect("ingestion listener exists");
    listeners.shutdown().await;
    background.abort();
    if let Some(notifications) = notifications {
        notifications.abort();
    }
    result??;
    Ok(())
}

fn read_config_file(variable: &str, max_bytes: usize) -> io::Result<String> {
    let path = env::var_os(variable).ok_or_else(|| {
        io::Error::other(format!("{variable} must point to a configuration file"))
    })?;
    let mut contents = String::new();
    fs::File::open(path)?
        .take(max_bytes as u64 + 1)
        .read_to_string(&mut contents)?;
    if contents.len() > max_bytes {
        return Err(io::Error::other(format!(
            "{variable} file exceeds its configured limit"
        )));
    }
    Ok(contents)
}

fn check_state_directory(journal_path: &Path) -> io::Result<()> {
    let directory = journal_path
        .parent()
        .filter(|directory| !directory.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    check_private_directory(directory)
}

fn check_private_directory(directory: &Path) -> io::Result<()> {
    let metadata = fs::metadata(directory)?;
    if !metadata.is_dir() {
        return Err(io::Error::other("state storage must be a directory"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::other(
                "state directory must be private (mode 0700)",
            ));
        }
    }
    Ok(())
}

fn app(
    ingest: Ingest,
    offer: SourceOffer,
    read_api: Option<read_api::ReadApi>,
    admin: Option<Router>,
) -> Router {
    let mut router = ingest::routes(ingest);
    if let Some(api) = read_api {
        router = router.merge(read_api::routes(api));
    }
    if let Some(admin) = admin {
        router = router.merge(admin);
    }
    with_source(router, offer)
}

fn with_source(router: Router, offer: SourceOffer) -> Router {
    let landing = offer.clone();
    router
        .route("/", get(move || async move { landing.page() }))
        .route("/health/live", get(|| async { "live" }))
        .layer(middleware::from_fn(move |request: Request, next: Next| {
            let offer = offer.clone();
            async move {
                let mut response = next.run(request).await;
                offer.add_headers(response.headers_mut());
                response
            }
        }))
}

#[cfg(test)]
mod tests;
