#![cfg(target_os = "linux")]

use rusqlite::{Connection, ErrorCode};
use server_storage::{Journal, JournalError, JournalLimits, Record, SealLimits, Signal};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Command;

const APP: &str = "test.app";
const MAX_FILL_BYTES: usize = 32 * 1024 * 1024;
const ENOSPC: i32 = 28;

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn fill_volume(path: &Path) -> io::Result<()> {
    let mut filler = File::create_new(path)?;
    let block = [0x5a; 128 * 1024];
    let mut budget = MAX_FILL_BYTES;
    for slice in [&block[..], &block[..4096]] {
        while budget >= slice.len() {
            budget -= slice.len();
            let result = filler.write_all(slice).and_then(|()| filler.sync_data());
            match result {
                Err(error) if error.raw_os_error() == Some(ENOSPC) && slice.len() > 4096 => break,
                Err(error) if error.raw_os_error() == Some(ENOSPC) => return Ok(()),
                other => other?,
            }
        }
    }
    Err(io::Error::other(
        "test volume did not reach ENOSPC within 32 MiB",
    ))
}

fn count(database: &Path, sql: &str) -> i64 {
    Connection::open(database)
        .unwrap()
        .query_row(sql, [], |row| row.get(0))
        .unwrap()
}

#[test]
#[ignore = "requires a dedicated disposable Linux filesystem with less than 32 MiB free"]
fn kernel_enospc_rolls_back_ingestion_and_allows_seal_recovery() {
    let root = PathBuf::from(
        std::env::var_os("TELEMETRY_ENOSPC_TEST_DIRECTORY")
            .expect("set the test directory on a disposable tiny filesystem"),
    );
    assert!(root.is_absolute());
    let usage = Command::new("df").arg("-kP").arg(&root).output().unwrap();
    assert!(usage.status.success());
    let capacity_kib: u64 = std::str::from_utf8(&usage.stdout)
        .unwrap()
        .lines()
        .nth(1)
        .and_then(|line| line.split_ascii_whitespace().nth(1))
        .and_then(|capacity| capacity.parse().ok())
        .expect("could not read total filesystem capacity");
    assert!(
        capacity_kib <= (MAX_FILL_BYTES / 1024) as u64,
        "requires a disposable filesystem with at most 32 MiB total capacity"
    );
    let scratch = root.join(format!("telemetry-enospc-{}", std::process::id()));
    fs::create_dir(&scratch).unwrap();
    let scratch = Scratch(scratch);
    let database = scratch.0.join("journal.sqlite");
    let archive = scratch.0.join("archive");
    fs::create_dir(&archive).unwrap();
    let filler = scratch.0.join("filler");
    let mut journal = Journal::open(
        &database,
        JournalLimits {
            max_rows: 16,
            max_bytes: 4 * 1024 * 1024,
        },
    )
    .unwrap();
    let initial = Record {
        payload: "{}",
        delivery_key: Some(b"committed"),
    };
    assert_eq!(
        journal
            .append(APP, Signal::Logs, 1, &[initial])
            .unwrap()
            .inserted,
        1
    );
    let payload = format!("{{\"message\":\"{}\"}}", "x".repeat(512 * 1024));
    let batch = [
        Record {
            payload: "{}",
            delivery_key: Some(b"attempt-first"),
        },
        Record {
            payload: &payload,
            delivery_key: Some(b"attempt-second"),
        },
    ];

    fill_volume(&filler).unwrap();
    let error = journal.append(APP, Signal::Logs, 2, &batch).unwrap_err();
    assert!(
        matches!(
            error,
            JournalError::Sqlite(ref source) if source.sqlite_error_code() == Some(ErrorCode::DiskFull)
        ),
        "{error:?}"
    );
    assert_eq!(
        count(&database, "SELECT COUNT(*) FROM ingestion_journal"),
        1
    );
    fs::remove_file(&filler).unwrap();
    assert_eq!(
        journal
            .append(APP, Signal::Logs, 2, &batch)
            .unwrap()
            .inserted,
        2
    );
    assert_eq!(
        journal
            .process_pending(8, |_, _| Ok::<_, rusqlite::Error>(()))
            .unwrap(),
        3
    );

    let limits = SealLimits {
        max_rows: 8,
        max_bytes: 2 * 1024 * 1024,
    };
    fill_volume(&filler).unwrap();
    assert!(journal.seal_next(&archive, limits).is_err());
    assert_eq!(
        count(&database, "SELECT COUNT(*) FROM ingestion_archive_files"),
        0
    );
    assert_eq!(
        count(&database, "SELECT COUNT(*) FROM ingestion_journal"),
        3
    );
    fs::remove_file(&filler).unwrap();

    drop(journal);
    let mut journal = Journal::open(
        &database,
        JournalLimits {
            max_rows: 16,
            max_bytes: 4 * 1024 * 1024,
        },
    )
    .unwrap();
    let archived = journal.seal_next(&archive, limits).unwrap().unwrap();
    assert_eq!(archived.row_count, 3);
    assert!(journal.seal_next(&archive, limits).unwrap().is_none());
    assert_eq!(
        journal
            .append(APP, Signal::Logs, 2, &batch)
            .unwrap()
            .duplicates,
        2
    );
    assert_eq!(
        count(&database, "SELECT COUNT(*) FROM ingestion_archive_files"),
        1
    );
}
