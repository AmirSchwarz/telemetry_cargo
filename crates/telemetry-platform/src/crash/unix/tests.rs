use super::*;
use crate::crash::{CrashMarker, CrashMarkerConsent};
use std::fs::DirBuilder;
use std::os::unix::fs::{symlink, DirBuilderExt, PermissionsExt};
use std::panic;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const CHILD_DIRECTORY: &str = "TELEMETRY_MARKER_TEST_DIRECTORY";
const CHILD_MODE: &str = "TELEMETRY_MARKER_TEST_MODE";
static TEST_DIR_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let unique = TEST_DIR_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "telemetry-crash-marker-{}-{now}-{unique}",
            std::process::id()
        ));
        DirBuilder::new().mode(0o700).create(&directory).unwrap();
        Self(directory)
    }

    fn marker(&self) -> PathBuf {
        self.0.join(NAME)
    }

    fn run_child(&self, mode: &str) {
        let outcome = Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "crash::unix::tests::marker_subprocess",
            ])
            .env(CHILD_DIRECTORY, &self.0)
            .env(CHILD_MODE, mode)
            .output()
            .unwrap();
        assert!(
            outcome.status.success(),
            "child result: {}\n{}\n{}",
            outcome.status,
            String::from_utf8_lossy(&outcome.stdout),
            String::from_utf8_lossy(&outcome.stderr)
        );
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn start(directory: &Path) -> CrashMarker {
    CrashMarker::start(directory, CrashMarkerConsent::Granted)
        .unwrap()
        .unwrap()
}

#[test]
fn denial_is_a_no_op_and_discard_does_not_arm_a_new_session() {
    let directory = TestDirectory::new();
    let absent = directory.0.join("does-not-exist");
    assert!(CrashMarker::start(&absent, CrashMarkerConsent::default())
        .unwrap()
        .is_none());
    CrashMarker::discard_previous(&absent).unwrap();
    CrashMarker::discard_previous(&directory.0).unwrap();
    assert!(!absent.exists());
    assert!(!directory.marker().exists());

    let session = start(&directory.0);
    assert_eq!(session.previous_exit(), PreviousExit::NoMarker);
    drop(session);
    CrashMarker::start(&directory.0, CrashMarkerConsent::Denied).unwrap();
    assert_eq!(fs::read(directory.marker()).unwrap(), RUNNING);
    CrashMarker::discard_previous(&directory.0).unwrap();
    assert_eq!(fs::metadata(directory.marker()).unwrap().len(), 0);
    start(&directory.0).finish().unwrap();
}

#[test]
fn exclusive_lock_prevents_recovery_or_erasure_while_session_is_running() {
    let directory = TestDirectory::new();
    let session = start(&directory.0);
    assert!(matches!(
        CrashMarker::start(&directory.0, CrashMarkerConsent::Granted),
        Err(CrashMarkerError::InUse)
    ));
    assert!(matches!(
        CrashMarker::discard_previous(&directory.0),
        Err(CrashMarkerError::InUse)
    ));
    directory.run_child("busy");
    session.finish().unwrap();
    let fresh = start(&directory.0);
    assert_eq!(fresh.previous_exit(), PreviousExit::NoMarker);
    fresh.finish().unwrap();
}

#[test]
fn unclean_exit_without_a_panic_does_not_claim_one() {
    let directory = TestDirectory::new();
    directory.run_child("unclean");
    let session = start(&directory.0);
    assert_eq!(session.previous_exit(), PreviousExit::AbnormalTermination);
    assert_eq!(fs::read(directory.marker()).unwrap(), RUNNING);
    session.finish().unwrap();
}

#[test]
fn panic_hook_chains_and_recovers_only_fixed_marker_state() {
    let directory = TestDirectory::new();
    directory.run_child("panic");
    assert_eq!(fs::read(directory.marker()).unwrap(), PANICKED);
    assert_eq!(
        fs::metadata(directory.marker())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let session = start(&directory.0);
    assert_eq!(session.previous_exit(), PreviousExit::RustPanicObserved);
    session.finish().unwrap();
    assert_eq!(fs::metadata(directory.marker()).unwrap().len(), 0);
}

#[test]
fn withdrawal_clears_state_and_disarms_installed_wrapper() {
    let directory = TestDirectory::new();
    directory.run_child("withdraw");
    assert_eq!(fs::metadata(directory.marker()).unwrap().len(), 0);
    let session = start(&directory.0);
    assert_eq!(session.previous_exit(), PreviousExit::NoMarker);
    session.finish().unwrap();
}

#[test]
fn malformed_marker_is_indeterminate_and_reset_to_bounded_format() {
    let directory = TestDirectory::new();
    let marker = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(directory.marker())
        .unwrap();
    marker.set_len(1024 * 1024).unwrap();
    drop(marker);
    let session = start(&directory.0);
    assert_eq!(session.previous_exit(), PreviousExit::Indeterminate);
    assert_eq!(fs::read(directory.marker()).unwrap(), RUNNING);
    session.finish().unwrap();
}

#[test]
fn rejects_shared_directories_symlinks_and_multiple_links() {
    let directory = TestDirectory::new();
    fs::set_permissions(&directory.0, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(
        CrashMarker::start(&directory.0, CrashMarkerConsent::Granted),
        Err(CrashMarkerError::PrivateDirectoryRequired)
    ));
    assert!(!directory.marker().exists());
    fs::set_permissions(&directory.0, fs::Permissions::from_mode(0o700)).unwrap();

    let target = directory.0.join("other-file");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&target)
        .unwrap();
    file.write_all_at(b"unchanged", 0).unwrap();
    drop(file);
    symlink(&target, directory.marker()).unwrap();
    assert!(matches!(
        CrashMarker::start(&directory.0, CrashMarkerConsent::Granted),
        Err(CrashMarkerError::InsecureMarker)
    ));
    fs::remove_file(directory.marker()).unwrap();
    fs::hard_link(&target, directory.marker()).unwrap();
    assert!(matches!(
        CrashMarker::discard_previous(&directory.0),
        Err(CrashMarkerError::InsecureMarker)
    ));
    assert_eq!(fs::read(target).unwrap(), b"unchanged");
}

#[test]
#[ignore = "subprocess fixture driven by the marker recovery tests"]
fn marker_subprocess() {
    let (Some(directory), Ok(mode)) =
        (std::env::var_os(CHILD_DIRECTORY), std::env::var(CHILD_MODE))
    else {
        return;
    };
    let directory = PathBuf::from(directory);
    if mode == "busy" {
        assert!(matches!(
            CrashMarker::start(&directory, CrashMarkerConsent::Granted),
            Err(CrashMarkerError::InUse)
        ));
        return;
    }
    let marker = start(&directory);
    if mode == "unclean" {
        // The subprocess exits without running Rust destructors.
        std::process::exit(0);
    }

    let called = Arc::new(AtomicUsize::new(0));
    let host_calls = called.clone();
    panic::set_hook(marker.wrap_panic_hook(Box::new(move |_| {
        host_calls.fetch_add(1, Ordering::Relaxed);
    })));
    assert!(panic::catch_unwind(|| panic!("synthetic payload must not be recorded")).is_err());
    assert_eq!(called.load(Ordering::Relaxed), 1);
    if mode == "withdraw" {
        marker.withdraw().unwrap();
        assert!(panic::catch_unwind(|| panic!("opted out")).is_err());
        assert_eq!(called.load(Ordering::Relaxed), 2);
    }
    std::process::exit(0);
}

#[test]
fn crash_report_store_preserves_one_bounded_locked_record() {
    use crate::crash::CrashReportStore;

    let directory = TestDirectory::new();
    let path = directory.0.join("crash-report.v1");
    CrashReportStore::discard(&directory.0).unwrap();
    assert!(!path.exists());
    let store = CrashReportStore::open(&directory.0).unwrap();
    assert!(matches!(
        CrashReportStore::open(&directory.0),
        Err(CrashMarkerError::InUse)
    ));
    assert!(store.read().unwrap().is_none());
    store.write(b"synthetic stack").unwrap();
    assert!(store.write(&[b'a'; 5000]).is_err());
    assert_eq!(
        store.read().unwrap().as_deref(),
        Some(b"synthetic stack".as_slice())
    );
    drop(store);

    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(11)
        .unwrap();
    let store = CrashReportStore::open(&directory.0).unwrap();
    assert!(store.read().unwrap().is_none());
    drop(store);
    CrashReportStore::discard(&directory.0).unwrap();
    assert_eq!(fs::metadata(path).unwrap().len(), 0);
}
