#![cfg(all(target_os = "linux", target_env = "gnu"))]

//! Kill a synthetic sealer after rename and before directory sync/catalog commit.
//! The kernel and filesystem remain running throughout this test.

use rusqlite::Connection;
use server_storage::{AppendOutcome, Journal, JournalLimits, Record, SealLimits, Signal};
use std::fs;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const APP: &str = "seal.kill.fixture";
const RECEIVED_MS: i64 = 1_700_000_000_000;
const LIMITS: JournalLimits = JournalLimits {
    max_rows: 8,
    max_bytes: 4096,
};
const SEAL: SealLimits = SealLimits {
    max_rows: 8,
    max_bytes: 4096,
};
const RECORD: Record<'static> = Record {
    payload: r#"{"app_id":"seal.kill.fixture","category":"error","event_type":"capture_error","severity_number":17}"#,
    delivery_key: Some(b"synthetic-seal-delivery-key"),
};
const CHILD_ROOT: &str = "TELEMETRY_SEAL_TEST_CHILD_ROOT";
const STOP_TARGET: &str = "TELEMETRY_SEAL_TEST_STOP_TARGET";

// Resolve the actual libc rename and stop only after it succeeds on the
// fixture archive. The test binary runs the ordinary production sealer.
const INTERPOSER: &str = r#"
#include <dlfcn.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int rename(const char *old_path, const char *new_path) {
    typedef int (*rename_function)(const char *, const char *);
    rename_function actual = (rename_function)dlsym(RTLD_NEXT, "rename");
    if (actual == NULL) {
        _exit(97);
    }
    int result = actual(old_path, new_path);
    if (result == 0) {
        const char *target = getenv("TELEMETRY_SEAL_TEST_STOP_TARGET");
        if (target != NULL && strcmp(target, new_path) == 0) {
            raise(SIGSTOP);
        }
    }
    return result;
}
"#;

#[test]
#[ignore = "spawned by the process-kill test with an isolated fixture"]
fn seal_child() {
    let Some(root) = std::env::var_os(CHILD_ROOT) else {
        return;
    };
    let root = PathBuf::from(root);
    let mut journal = Journal::open(root.join("journal.sqlite"), LIMITS).unwrap();
    journal.seal_next(&root.join("archive"), SEAL).unwrap();
    panic!("sealer reached the end without stopping at the rename boundary");
}

#[test]
fn process_kill_after_rename_reuses_verified_file_and_reclaims_journal() {
    let root = Scratch::new();
    let database = root.0.join("journal.sqlite");
    let archive = root.0.join("archive");
    let published = archive.join("archive-00000000000000000001.parquet");
    let interposer = compile_interposer(&root.0);

    {
        let mut journal = Journal::open(&database, LIMITS).unwrap();
        assert_eq!(
            journal
                .append(APP, Signal::Logs, RECEIVED_MS, &[RECORD])
                .unwrap(),
            AppendOutcome {
                inserted: 1,
                duplicates: 0
            },
        );
        assert_eq!(
            journal
                .process_pending(8, |_, _| Ok::<_, rusqlite::Error>(()))
                .unwrap(),
            1,
        );
    }

    let mut child = SealChild(
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "seal_child"])
            .env(CHILD_ROOT, &root.0)
            .env(STOP_TARGET, &published)
            .env("LD_PRELOAD", interposer)
            .spawn()
            .unwrap(),
    );
    child.wait_stopped();
    assert!(published.is_file());
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(9));

    let bytes = fs::read(&published).unwrap();
    let checksum = blake3::hash(&bytes).to_hex().to_string();
    {
        let database = Connection::open(&database).unwrap();
        let intent: (i64, i64, String) = database
            .query_row(
                "SELECT first_sequence, byte_size, checksum FROM ingestion_archive_intent",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(intent, (1, bytes.len() as i64, checksum.clone()));
        let catalog_rows: i64 = database
            .query_row("SELECT count(*) FROM ingestion_archive_files", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(catalog_rows, 0);
        let pending: (String, i64, Option<i64>) = database
            .query_row(
                "SELECT payload, processed, archive_file_id FROM ingestion_journal",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(pending, (RECORD.payload.to_owned(), 1, None));
    }

    let mut journal = Journal::open(&database, LIMITS).unwrap();
    let recovered = journal.seal_next(&archive, SEAL).unwrap().unwrap();
    assert_eq!((recovered.id, recovered.row_count), (1, 1));
    assert_eq!(recovered.blake3, checksum);
    assert_eq!(fs::read(&published).unwrap(), bytes);
    assert!(journal.seal_next(&archive, SEAL).unwrap().is_none());
    assert_eq!(journal.archive_page(APP, 0, 1, 10).unwrap(), [recovered]);
    assert_eq!(
        journal
            .append(APP, Signal::Logs, RECEIVED_MS, &[RECORD])
            .unwrap(),
        AppendOutcome {
            inserted: 0,
            duplicates: 1
        },
    );
    let database = Connection::open(&database).unwrap();
    let state: (i64, i64, i64) = database
        .query_row(
            "SELECT
             (SELECT count(*) FROM ingestion_archive_files WHERE reclaimed = 1),
             (SELECT count(*) FROM ingestion_archive_intent),
             (SELECT count(*) FROM ingestion_journal WHERE payload <> '')",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(state, (1, 0, 0));
}

fn compile_interposer(root: &Path) -> PathBuf {
    let source = root.join("pause_rename.c");
    let library = root.join("pause_rename.so");
    fs::write(&source, INTERPOSER).unwrap();
    let output = Command::new("cc")
        .args([
            "-std=c99", "-Wall", "-Wextra", "-Werror", "-fPIC", "-shared",
        ])
        .arg(&source)
        .arg("-ldl")
        .arg("-o")
        .arg(&library)
        .output()
        .expect("GNU/Linux process-kill fixture requires a native C compiler named cc");
    assert!(
        output.status.success(),
        "cannot build test-only rename interposer: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    library
}

struct SealChild(Child);

impl SealChild {
    fn wait_stopped(&mut self) {
        let limit = Instant::now() + Duration::from_secs(10);
        let status_file = format!("/proc/{}/status", self.0.id());
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                panic!("seal child exited before reaching rename: {status}");
            }
            if fs::read_to_string(&status_file)
                .unwrap()
                .lines()
                .find_map(|line| line.strip_prefix("State:"))
                .is_some_and(|state| state.trim_start().starts_with('T'))
            {
                return;
            }
            assert!(Instant::now() < limit, "seal child did not reach rename");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for SealChild {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "telemetry-seal-process-kill-{}-{unique}",
            std::process::id()
        ));
        fs::create_dir(&root).unwrap();
        let root = root.canonicalize().unwrap();
        fs::create_dir(root.join("archive")).unwrap();
        Self(root)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
