use super::*;
use flate2::{write::GzEncoder, Compression};
use reqwest::{Client, StatusCode};
use rusqlite::Connection;
use serde_json::{json, Value};
use server_otlp::IdentifierPolicy;
use std::io::Write;
use std::path::PathBuf;
use uuid::Uuid;

const REVISION: &str = "9215c6e87d9dcf2894b2e9ea525a50b4bf31f1fa";
const FIXTURE: &str = include_str!("../../../tests/fixtures/otlp-sdk-v1.json");

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let path = env::temp_dir().join(format!("telemetry-server-test-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn configuring_either_secondary_bind_separates_all_roles() {
    let ingestion = loopback(4318);
    let analysis = loopback(14319);
    let admin = loopback(14320);
    assert_eq!(secondary_addresses(ingestion, None, None).unwrap(), None);
    assert_eq!(
        secondary_addresses(ingestion, Some(analysis), None).unwrap(),
        Some((analysis, loopback(4320)))
    );
    assert_eq!(
        secondary_addresses(ingestion, None, Some(admin)).unwrap(),
        Some((loopback(4319), admin))
    );
    assert!(secondary_addresses(ingestion, Some(loopback(0)), Some(admin)).is_err());
    assert!(
        secondary_addresses(ingestion, Some("[::1]:4318".parse().unwrap()), Some(admin)).is_err()
    );
}

#[test]
fn retention_overrides_only_the_configured_application() {
    let configuration: RetentionConfiguration = serde_json::from_value(json!({
        "app_days": 90,
        "category_days": {"diagnostics": 180, "usage_session": 30},
        "apps": {"example.app": {
            "app_days": 60,
            "category_days": {"diagnostics": 20},
            "fingerprint_days": 365,
            "archive_quota_bytes": 1_000_000,
            "category_quota_bytes": {"diagnostics": 500_000}
        }}
    }))
    .unwrap();
    let age = |days: u64| std::time::Duration::from_secs(days * 86_400);
    let first = archive_retention(&configuration, "example.app", Some(age(7)))
        .unwrap()
        .unwrap();
    let second = archive_retention(&configuration, "another.app", Some(age(7)))
        .unwrap()
        .unwrap();
    assert_eq!(first.default_age, Some(age(60)));
    assert_eq!(first.category_ages["diagnostics"], age(20));
    assert_eq!(first.category_ages["usage_session"], age(30));
    assert_eq!(second.default_age, Some(age(90)));
    assert_eq!(second.category_ages["diagnostics"], age(180));
    assert_eq!(first.archive_quota.unwrap().get(), 1_000_000);
    assert_eq!(first.category_quotas["diagnostics"].get(), 500_000);
    assert!(second.category_quotas.is_empty());
    assert_eq!(
        configuration.apps["example.app"]
            .fingerprint_days
            .unwrap()
            .get(),
        365
    );
}

#[test]
fn ingests_sdk_signals_and_acknowledges_only_committed_rows() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(check_sdk_ingestion());
}

async fn check_sdk_ingestion() {
    let dir = TestDirectory::new();
    let path = dir.0.join("journal.sqlite");
    let limits = JournalLimits {
        max_rows: 3,
        max_bytes: 64 * 1024,
    };
    let journal = Journal::open(&path, limits).unwrap();
    let archive = dir.0.join("archive");
    fs::create_dir(&archive).unwrap();
    let mut worker = worker::Worker::new(
        Journal::open(&path, limits).unwrap(),
        &path,
        archive.clone(),
    )
    .unwrap();
    use crate::{
        auth::TokenHash,
        credentials::{CredentialManager, CredentialRole, CredentialSeed},
    };
    let (read_token, read_hash) = auth::generate_token().unwrap();
    let (token, hash) = auth::generate_token().unwrap();
    let (other_token, other_hash) = auth::generate_token().unwrap();
    let (other_read, other_read_hash) = auth::generate_token().unwrap();
    let seeds = [
        ("example.app", CredentialRole::Ingestion, hash),
        ("example.app", CredentialRole::Analysis, read_hash),
        ("another.app", CredentialRole::Ingestion, other_hash),
        ("another.app", CredentialRole::Analysis, other_read_hash),
    ]
    .into_iter()
    .map(|(app, role, hash)| CredentialSeed {
        app_id: app.into(),
        role,
        token: TokenHash::parse(&hash).unwrap(),
    })
    .collect();
    let credentials = CredentialManager::open(
        &path,
        vec!["example.app".into(), "another.app".into()],
        seeds,
    )
    .unwrap();
    let read_api = read_api::ReadApi::new(
        credentials.clone(),
        Journal::open(&path, limits).unwrap(),
        archive.clone(),
        path.clone(),
        false,
    )
    .with_remote_settings(std::collections::BTreeMap::from([(
        "example.app".into(),
        telemetry_schema::RemoteSettings {
            schema_version: 1,
            app_id: "example.app".into(),
            revision: 1,
            expires_at_unix_ms: worker::unix_millis().unwrap() as u64 + 60_000,
            upload_interval_ms: 120_000,
            batch_size: 128,
        },
    )]));
    let source = SourceOffer::new("https://example.test/complete-source", REVISION).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let vocabulary = json!({
        "releases": ["1.0.0"],
        "platforms": ["linux"],
        "sdk_versions": ["0.1.0"],
        "properties": {"error": {"code": ["import.failed"]}},
        "metrics": ["documents.imported"],
        "spans": ["document.ocr"]
    });
    let application = |id: &str| {
        ingest::IngestApp::new(
            id.into(),
            IdentifierPolicy::new(serde_json::from_value(vocabulary.clone()).unwrap()).unwrap(),
        )
    };
    let service = app(
        Ingest::new(
            vec![application("example.app"), application("another.app")],
            credentials,
            journal,
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
        ),
        source,
        Some(read_api),
        None,
    );
    let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });
    let client = Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap();
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    let database = Connection::open(&path).unwrap();

    let policy = client
        .get(format!("{base}/v1/config?app=another.app"))
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<telemetry_schema::RemoteSettings>()
        .await
        .unwrap();
    assert_eq!(policy.app_id, "example.app");
    assert_eq!(policy.batch_size, 128);
    let no_policy = client
        .get(format!("{base}/v1/config"))
        .bearer_auth(&other_read)
        .send()
        .await
        .unwrap();
    assert_eq!(no_policy.status(), StatusCode::NOT_FOUND);
    for route in [
        "/v1/config",
        "/api/v1/apps",
        "/api/v1/schemas",
        "/api/v1/errors?app=example.app",
        "/api/v1/errors/0000000000000000000000000000000000000000000000000000000000000000/dimensions?app=example.app",
        "/api/v1/alerts?app=example.app",
        "/api/v1/partitions?app=example.app",
        "/api/v1/sync/manifest?app=example.app",
        "/api/v1/files/1?app=example.app",
    ] {
        let response = client
            .get(format!("{base}{route}"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{route}");
    }
    let response = client
        .post(format!("{base}/api/v1/sync/lease?app=example.app"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let unauthorized = client
        .post(format!("{base}/v1/logs"))
        .json(&fixture["/v1/logs"])
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

    #[cfg(feature = "protobuf")]
    for endpoint in ["/v1/logs", "/v1/metrics", "/v1/traces"] {
        let response = client
            .post(format!("{base}{endpoint}"))
            .bearer_auth(&token)
            .header("content-type", "application/x-protobuf")
            .body(Vec::new())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], "application/x-protobuf");
        assert!(response.bytes().await.unwrap().is_empty());
        assert_eq!(row_count(&database), 0);
    }

    let mut spoof = fixture["/v1/logs"].clone();
    for attribute in spoof["resourceLogs"][0]["resource"]["attributes"]
        .as_array_mut()
        .unwrap()
    {
        if attribute["key"] == "service.name" {
            attribute["value"]["stringValue"] = json!("another.app");
        }
    }
    let response = client
        .post(format!("{base}/v1/logs"))
        .bearer_auth(&token)
        .json(&spoof)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(row_count(&database), 0);

    let oversized = vec![b' '; server_otlp::MAX_BODY_BYTES + 1];
    let mut compressed_oversized = GzEncoder::new(Vec::new(), Compression::default());
    compressed_oversized.write_all(&oversized).unwrap();
    for (encoding, body) in [
        ("identity", oversized),
        ("gzip", compressed_oversized.finish().unwrap()),
    ] {
        let response = client
            .post(format!("{base}/v1/metrics"))
            .bearer_auth(&token)
            .header("content-type", "application/json")
            .header("content-encoding", encoding)
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "{encoding}"
        );
        assert_eq!(row_count(&database), 0);
    }

    let mut metric = fixture["/v1/metrics"].clone();
    metric["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]["sum"]["dataPoints"][0]
        ["attributes"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "key": "telemetry.delivery_id",
            "value": {"stringValue": "00112233-4455-4677-8899-aabbccddee02"}
        }));
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(metric.to_string().as_bytes()).unwrap();
    let response = client
        .post(format!("{base}/v1/metrics"))
        .bearer_auth(&token)
        .header("content-type", "application/json")
        .header("content-encoding", "gzip")
        .body(gzip.finish().unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "{}",
        response.text().await.unwrap()
    );
    assert_eq!(row_count(&database), 1);

    // A changed HTTP encoding still represents the same queued metric.
    let replayed_metric = client
        .post(format!("{base}/v1/metrics"))
        .bearer_auth(&token)
        .json(&metric)
        .send()
        .await
        .unwrap();
    assert_eq!(replayed_metric.status(), StatusCode::OK);
    assert_eq!(row_count(&database), 1);

    for (signal, expected) in [("logs", 2), ("logs", 2), ("traces", 3)] {
        let endpoint = format!("/v1/{signal}");
        let mut payload = fixture[&endpoint].clone();
        if signal == "traces" {
            payload["resourceSpans"][0]["scopeSpans"][0]["spans"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name":"invalid"}));
        }
        let response = client
            .post(format!("{base}{endpoint}"))
            .bearer_auth(&token)
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "{}",
            response.text().await.unwrap()
        );
        assert_eq!(response.headers()["x-telemetry-source-revision"], REVISION);
        let body = response.json::<Value>().await.unwrap();
        if signal == "traces" {
            assert_eq!(body["partialSuccess"]["rejectedSpans"], "1");
        } else {
            assert_eq!(body, json!({}));
        }
        assert_eq!(row_count(&database), expected);
    }
    let full = client
        .post(format!("{base}/v1/metrics"))
        .bearer_auth(&token)
        .json(&fixture["/v1/metrics"])
        .send()
        .await
        .unwrap();
    assert_eq!(full.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(full.headers()["retry-after"], "1");
    assert_eq!(row_count(&database), 3);
    let readiness = client
        .get(format!("{base}/health/ready"))
        .send()
        .await
        .unwrap();
    assert_eq!(readiness.status(), StatusCode::SERVICE_UNAVAILABLE);
    let manifest = format!("{base}/api/v1/sync/manifest");
    let response = client
        .get(&manifest)
        .query(&[("app", "example.app")])
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = client
        .get(&manifest)
        .query(&[("app", "another.app")])
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    // One tick completes the startup snapshot. Capacity pressure then
    // schedules a three-partition snapshot for the newly accepted rows.
    for _ in 0..4 {
        worker.tick().unwrap();
    }
    let response = client
        .get(&manifest)
        .query(&[("app", "example.app")])
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let files = response["files"].as_array().unwrap();
    assert_eq!(files.len(), 3);
    for file in files {
        let id = file["id"].as_i64().unwrap();
        let uri = format!("{base}/api/v1/files/{id}?app=example.app");
        let downloaded = client
            .get(&uri)
            .bearer_auth(&read_token)
            .send()
            .await
            .unwrap();
        assert_eq!(downloaded.status(), StatusCode::OK);
        let tag = downloaded.headers()["etag"].clone();
        let bytes = downloaded.bytes().await.unwrap();
        assert!(bytes.starts_with(b"PAR1") && bytes.ends_with(b"PAR1"));
        assert_eq!(
            blake3::hash(&bytes).to_hex().as_str(),
            file["blake3"].as_str().unwrap()
        );
        let range = client
            .get(&uri)
            .bearer_auth(&read_token)
            .header("Range", "bytes=-4")
            .send()
            .await
            .unwrap();
        assert_eq!(range.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(range.bytes().await.unwrap().as_ref(), b"PAR1");
        let unchanged = client
            .get(&uri)
            .bearer_auth(&read_token)
            .header("If-None-Match", tag)
            .send()
            .await
            .unwrap();
        assert_eq!(unchanged.status(), StatusCode::NOT_MODIFIED);
    }
    let groups = client
        .get(format!("{base}/api/v1/errors?app=example.app"))
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(groups["errors"][0]["count"], 1);
    assert_eq!(groups["errors"][0]["status"], "new");

    let alerts = client
        .get(format!("{base}/api/v1/alerts?app=example.app"))
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(alerts["alerts"].as_array().unwrap().len(), 1);
    assert_eq!(alerts["alerts"][0]["rule"], "new");
    assert_eq!(alerts["alerts"][0]["status"], "pending");
    assert_eq!(
        alerts["alerts"][0]["fingerprint"],
        groups["errors"][0]["fingerprint"]
    );

    let lease_uri = format!("{base}/api/v1/sync/lease?app=example.app");
    let lease = client
        .post(&lease_uri)
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let lease_token = lease["token"].as_str().unwrap();
    assert_eq!(lease["through_id"], response["through_id"]);

    let mut retention = Journal::open(&path, limits).unwrap();
    let now = worker::unix_millis().unwrap();
    let high_water = response["through_id"].as_i64().unwrap();
    let id = files[0]["id"].as_i64().unwrap();
    assert_eq!(retention.retire_archives(i64::MAX, now, 3).unwrap(), 3);

    let stale = client
        .get(format!(
            "{manifest}?app=example.app&snapshot=1&through_id={high_water}&after_id={high_water}&revision=0"
        ))
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::CONFLICT);
    let retired_view = client
        .get(format!("{manifest}?app=example.app&snapshot=1"))
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(retired_view["through_id"], high_water);
    assert_eq!(retired_view["revision"], 1);
    assert_eq!(retired_view["files"], json!([]));
    let legacy = client
        .get(format!("{manifest}?app=example.app"))
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap();
    assert_eq!(legacy.status(), StatusCode::CONFLICT);
    let leased = client
        .get(format!("{manifest}?app=example.app&snapshot=1"))
        .header("x-telemetry-archive-lease", lease_token)
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(leased, response);
    assert_eq!(
        retention
            .cleanup_retired_archives(&archive, now + 300_000, 3)
            .unwrap(),
        0
    );
    let released = client
        .delete(lease_uri)
        .header("x-telemetry-archive-lease", lease_token)
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap();
    assert_eq!(released.status(), StatusCode::NO_CONTENT);
    let expired = client
        .get(format!("{manifest}?app=example.app&snapshot=1"))
        .header("x-telemetry-archive-lease", lease_token)
        .bearer_auth(&read_token)
        .send()
        .await
        .unwrap();
    assert_eq!(expired.status(), StatusCode::CONFLICT);

    let file_uri = format!("{base}/api/v1/files/{id}?app=example.app");
    assert_eq!(
        client
            .get(&file_uri)
            .bearer_auth(&read_token)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        retention
            .cleanup_retired_archives(&archive, now, 3)
            .unwrap(),
        0
    );
    assert_eq!(
        retention
            .cleanup_retired_archives(&archive, now + 300_000, 3)
            .unwrap(),
        3
    );
    assert_eq!(
        client
            .get(file_uri)
            .bearer_auth(&read_token)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );

    #[cfg(feature = "protobuf")]
    {
        use std::{collections::BTreeMap, time::Duration};
        use telemetry_transport::{OtlpHttpTransport, Transport};

        let event = telemetry_schema::Event {
            schema_version: telemetry_schema::SCHEMA_VERSION,
            event_id: Uuid::new_v4().to_string(),
            app_id: "example.app".into(),
            app_version: "1.0.0".into(),
            platform: "linux".into(),
            sdk_version: "0.1.0".into(),
            category: telemetry_schema::Category::UsageAggregate,
            event_name: "metric.increment".into(),
            occurred_at: worker::unix_millis().unwrap() as u64,
            properties: BTreeMap::from([
                ("name".into(), json!("documents.imported")),
                ("amount".into(), json!(-2.0)),
            ]),
            session_id: None,
            workflow_id: None,
        };
        let before = row_count(&database);
        let binary_url = base.clone();
        tokio::task::spawn_blocking(move || {
            let client = OtlpHttpTransport::new(&binary_url, Some(token), BTreeMap::new(), true)
                .unwrap()
                .with_protobuf()
                .with_metric_delivery_ids()
                .with_gzip();
            for attempt in 0..2 {
                let report =
                    client.send_report(std::slice::from_ref(&event), Duration::from_secs(2));
                assert!(
                    report.error.is_none(),
                    "binary ingest response {attempt}: {:?}",
                    report.error
                );
                assert_eq!(
                    report.consumed.as_slice(),
                    std::slice::from_ref(&event.event_id)
                );
            }
        })
        .await
        .unwrap();
        assert_eq!(row_count(&database), before + 1);
    }
    let mut scoped = fixture["/v1/logs"].clone();
    for attribute in scoped["resourceLogs"][0]["resource"]["attributes"]
        .as_array_mut()
        .unwrap()
    {
        if attribute["key"] == "service.name" {
            attribute["value"]["stringValue"] = json!("another.app");
        }
    }
    let response = client
        .post(format!("{base}/v1/logs"))
        .bearer_auth(&other_token)
        .json(&scoped)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let count: i64 = database
        .query_row(
            "SELECT COUNT(*) FROM ingestion_journal WHERE app_id='another.app'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    let scopes: Value = client
        .get(format!("{base}/api/v1/apps"))
        .bearer_auth(&other_read)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(scopes, json!({"apps": ["another.app"]}));
    let refused = client
        .get(format!("{base}/api/v1/errors?app=example.app"))
        .bearer_auth(&other_read)
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);
    server.abort();
    let _ = server.await;
}

fn row_count(database: &Connection) -> i64 {
    database
        .query_row("SELECT COUNT(*) FROM ingestion_journal", [], |row| {
            row.get(0)
        })
        .unwrap()
}

#[test]
fn enabled_compaction_replaces_a_drained_partition_and_preserves_a_read_lease() {
    let dir = TestDirectory::new();
    let database = dir.0.join("journal.sqlite");
    let archive = dir.0.join("archive");
    fs::create_dir(&archive).unwrap();
    let limits = JournalLimits {
        max_rows: 10,
        max_bytes: 64 * 1024,
    };
    let mut observer = Journal::open(&database, limits).unwrap();
    let now = worker::unix_millis().unwrap();
    for amount in [1.0, -0.5] {
        let payload = json!({
            "schema_version": 1,
            "category": "usage_aggregate",
            "metric": {"name": "documents.imported", "amount": amount}
        })
        .to_string();
        observer
            .append(
                "example.app",
                server_storage::Signal::Metrics,
                now,
                &[server_storage::Record {
                    payload: &payload,
                    delivery_key: None,
                }],
            )
            .unwrap();
        let mut seal = worker::Worker::new(
            Journal::open(&database, limits).unwrap(),
            &database,
            archive.clone(),
        )
        .unwrap();
        seal.tick().unwrap();
    }
    let token = "a".repeat(64);
    let server_storage::ArchiveLeaseAcquire::Acquired(lease) = observer
        .acquire_archive_lease("example.app", &token, now)
        .unwrap()
    else {
        panic!("initial archive lease must succeed");
    };
    let mut compactor = worker::Worker::new(
        Journal::open(&database, limits).unwrap(),
        &database,
        archive.clone(),
    )
    .unwrap();
    compactor.enable_compaction(true);
    compactor.tick().unwrap();
    let (replacement_id, revision) = observer.archive_manifest_snapshot("example.app").unwrap();
    assert!(replacement_id > lease.through_id);
    assert_eq!(revision, lease.revision + 1);
    let current = observer
        .archive_page_at_revision("example.app", 0, replacement_id, 10, revision)
        .unwrap()
        .unwrap();
    assert_eq!(current.len(), 1);
    assert_eq!(current[0].row_count, 2);
    let deadline = worker::unix_millis().unwrap() + 5 * 60 * 1000;
    assert_eq!(
        observer
            .cleanup_retired_archives(&archive, deadline, 10)
            .unwrap(),
        0
    );
    let server_storage::ArchiveLeaseRead::Found { value, .. } = observer
        .archive_page_under_lease("example.app", &token, 0, 10, deadline)
        .unwrap()
    else {
        panic!("lease should hold both pre-compaction files");
    };
    assert_eq!(value.len(), 2);
    assert!(value.iter().all(|file| file.row_count == 1));
    observer
        .release_archive_lease("example.app", &token)
        .unwrap();
    assert_eq!(
        observer
            .cleanup_retired_archives(&archive, deadline, 10)
            .unwrap(),
        2
    );
}

#[test]
fn registered_grouping_labels_split_error_fingerprints() {
    let dir = TestDirectory::new();
    let database = dir.0.join("journal.sqlite");
    let archive = dir.0.join("archive");
    fs::create_dir(&archive).unwrap();
    let limits = JournalLimits {
        max_rows: 10,
        max_bytes: 64 * 1024,
    };
    let mut journal = Journal::open(&database, limits).unwrap();
    let mut worker = worker::Worker::new(
        Journal::open(&database, limits).unwrap(),
        &database,
        archive,
    )
    .unwrap();
    let now = worker::unix_millis().unwrap();
    for grouping_key in ["batch", "interactive", "batch"] {
        let payload = json!({
            "event_type": "error",
            "category": "diagnostics",
            "occurred_at_unix_nano": (now as u64) * 1_000_000,
            "severity_number": 17,
            "properties": {
                "code": "import.failed",
                "component": "import",
                "grouping_key": grouping_key
            }
        })
        .to_string();
        journal
            .append(
                "example.app",
                server_storage::Signal::Logs,
                now,
                &[server_storage::Record {
                    payload: &payload,
                    delivery_key: None,
                }],
            )
            .unwrap();
    }
    worker.tick().unwrap();
    let connection = Connection::open(database).unwrap();
    let summaries =
        server_errors::sqlite::list_summaries(&connection, "example.app", None, 10).unwrap();
    let counts: std::collections::BTreeSet<_> = summaries.iter().map(|row| row.count).collect();
    assert_eq!(summaries.len(), 2);
    assert_eq!(counts, [1, 2].into());
}
