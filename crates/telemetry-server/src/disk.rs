use server_storage::{QuotaPressure, RetentionRule};
use std::io;
use std::num::NonZeroU64;
use std::path::Path;

pub const MAX_ARCHIVE_ENTRIES: u32 = 100_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DiskUsage {
    /// Archive bytes are included when the caller requests a quota scan.
    pub stored_bytes: u64,
    pub journal_free_bytes: u64,
    pub archive_free_bytes: u64,
}

impl DiskUsage {
    /// Bytes to recover by scheduling retirements to fall strictly below
    /// the configured 90% quota threshold. Reserve-only pressure does not
    /// authorize archive eviction.
    pub fn quota_eviction_excess(self, quota: NonZeroU64) -> u64 {
        let largest_below_trigger = ((u128::from(quota.get()) * 9 - 1) / 10) as u64;
        self.stored_bytes.saturating_sub(largest_below_trigger)
    }

    pub fn pressure(self, rule: RetentionRule, recovery_reserve_bytes: u64) -> QuotaPressure {
        rule.quota_pressure(
            self.stored_bytes,
            self.journal_free_bytes.min(self.archive_free_bytes),
            recovery_reserve_bytes,
        )
    }
}

/// Measure free space and the SQLite files. An archive entry limit enables
/// the full scan required to enforce a byte quota on the archive directory.
/// The caller must handle measurement errors as unknown quota pressure.
pub fn measure(
    journal_path: &Path,
    archive_directory: &Path,
    max_archive_entries: Option<u32>,
) -> io::Result<DiskUsage> {
    if max_archive_entries.is_some_and(|limit| !(1..=MAX_ARCHIVE_ENTRIES).contains(&limit)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "archive scan limit is out of range",
        ));
    }
    platform::measure(journal_path, archive_directory, max_archive_entries)
}

#[cfg(unix)]
mod platform {
    use super::*;
    use rustix::fd::OwnedFd;
    use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags, Stat};
    use rustix::io::Errno;
    use std::os::unix::ffi::OsStrExt;
    use std::path::PathBuf;

    pub(super) fn measure(
        journal_path: &Path,
        archive_directory: &Path,
        max_archive_entries: Option<u32>,
    ) -> io::Result<DiskUsage> {
        let journal_name = journal_path.file_name().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "journal path must name a file")
        })?;
        let journal_directory = journal_path
            .parent()
            .filter(|directory| !directory.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let journal = open_directory(journal_directory)?;
        let archive = open_directory(archive_directory)?;

        let mut wal = journal_name.to_os_string();
        wal.push("-wal");
        let mut shm = journal_name.to_os_string();
        shm.push("-shm");
        let journal_names = [journal_name, wal.as_os_str(), shm.as_os_str()];

        let mut stored_bytes = 0u64;
        for (index, name) in journal_names.into_iter().enumerate() {
            match fs::statat(&journal, name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile => {
                    stored_bytes = stored_bytes.saturating_add(accounted_bytes(stat));
                }
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "journal and SQLite sidecars must be regular files",
                    ));
                }
                Err(Errno::NOENT) if index != 0 => {}
                Err(error) => return Err(error.into()),
            }
        }

        if let Some(limit) = max_archive_entries {
            let journal_stat = fs::fstat(&journal)?;
            let archive_stat = fs::fstat(&archive)?;
            let same_directory = journal_stat.st_dev == archive_stat.st_dev
                && journal_stat.st_ino == archive_stat.st_ino;
            let excluded = if same_directory {
                &journal_names[..]
            } else {
                &[]
            };
            stored_bytes = stored_bytes.saturating_add(archive_bytes(&archive, limit, excluded)?);
        }

        Ok(DiskUsage {
            stored_bytes,
            journal_free_bytes: available_bytes(&journal)?,
            archive_free_bytes: available_bytes(&archive)?,
        })
    }

    fn archive_bytes(
        archive: &OwnedFd,
        limit: u32,
        excluded: &[&std::ffi::OsStr],
    ) -> io::Result<u64> {
        let mut scanned = 0;
        let mut bytes = 0u64;
        for entry in Dir::read_from(archive)? {
            let entry = entry?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            scanned += 1;
            if scanned > limit {
                return Err(io::Error::other("archive scan limit exceeded"));
            }
            if excluded
                .iter()
                .any(|entry| entry.as_bytes() == name.to_bytes())
            {
                continue;
            }
            let stat = match fs::statat(archive, name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => stat,
                Err(Errno::NOENT) => continue,
                Err(error) => return Err(error.into()),
            };
            if FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile {
                bytes = bytes.saturating_add(accounted_bytes(stat));
            }
        }
        Ok(bytes)
    }

    fn open_directory(path: &Path) -> io::Result<OwnedFd> {
        let normalized: PathBuf = path.components().collect();
        Ok(fs::open(
            normalized,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::NOFOLLOW,
            Mode::empty(),
        )?)
    }

    fn accounted_bytes(stat: Stat) -> u64 {
        // Count filesystem rounding as well as file length. This is conservative
        // for sparse or compressed files even before the next allocation.
        let allocated = u64::try_from(i128::from(stat.st_blocks))
            .unwrap_or(0)
            .saturating_mul(512);
        allocated.max(u64::try_from(stat.st_size).unwrap_or(0))
    }

    fn available_bytes(directory: &OwnedFd) -> io::Result<u64> {
        let stat = fs::fstatvfs(directory)?;
        Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
    }
}

#[cfg(not(unix))]
mod platform {
    use super::*;

    pub(super) fn measure(
        _journal_path: &Path,
        _archive_directory: &Path,
        _max_archive_entries: Option<u32>,
    ) -> io::Result<DiskUsage> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "filesystem quota measurement requires Unix",
        ))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs;
    use std::num::NonZeroU64;
    use std::os::unix::fs::{symlink, MetadataExt};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn create() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "telemetry-disk-{}-{nanos}-{id}",
                std::process::id()
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn file(&self, name: &str, content_len: usize) -> u64 {
            let path = self.0.join(name);
            fs::write(&path, vec![1; content_len]).unwrap();
            let metadata = fs::metadata(path).unwrap();
            metadata.len().max(metadata.blocks() * 512)
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn counts_sqlite_sidecars_and_flat_regular_files_without_following_symlinks() {
        let storage = TestDirectory::create();
        fs::create_dir(storage.0.join("archive")).unwrap();
        fs::create_dir(storage.0.join("archive/nested")).unwrap();
        let wanted = storage.file("journal.sqlite", 173)
            + storage.file("journal.sqlite-wal", 2035)
            + storage.file("journal.sqlite-shm", 845)
            + storage.file("archive/archive-1.parquet", 4337)
            + storage.file("archive/.archive-2.tmp", 38);
        storage.file("archive/nested/archive-3.parquet", 30_000);
        storage.file("unrelated", 81_000);
        symlink(
            storage.0.join("unrelated"),
            storage.0.join("archive/outside"),
        )
        .unwrap();
        symlink(
            storage.0.join("archive"),
            storage.0.join("aliased-directory"),
        )
        .unwrap();

        let journal = storage.0.join("journal.sqlite");
        let usage = measure(&journal, &storage.0.join("archive"), Some(4)).unwrap();
        assert_eq!(usage.stored_bytes, wanted);
        assert!(usage.journal_free_bytes > 0);
        assert!(usage.archive_free_bytes > 0);
        assert!(measure(&journal, &storage.0.join("aliased-directory"), Some(4)).is_err());
        assert!(measure(&journal, &storage.0.join("aliased-directory"), None).is_err());
    }

    #[test]
    fn scan_limit_is_fail_closed_and_shared_root_counts_files_once() {
        let storage = TestDirectory::create();
        let journal_bytes =
            storage.file("journal.sqlite", 32) + storage.file("journal.sqlite-wal", 4369);
        let wanted = journal_bytes + storage.file("archive-1.parquet", 13);
        let journal = storage.0.join("journal.sqlite");
        assert!(measure(&journal, &storage.0, Some(0)).is_err());
        assert!(measure(&journal, &storage.0, Some(MAX_ARCHIVE_ENTRIES + 1)).is_err());
        assert!(measure(&journal, &storage.0, Some(2)).is_err());
        assert_eq!(
            measure(&journal, &storage.0, Some(3)).unwrap().stored_bytes,
            wanted
        );
        assert_eq!(
            measure(&journal, &storage.0, None).unwrap().stored_bytes,
            journal_bytes
        );
    }

    #[test]
    fn symlink_sidecar_is_rejected() {
        let storage = TestDirectory::create();
        storage.file("journal.sqlite", 32);
        storage.file("unrelated", 20_000);
        symlink(
            storage.0.join("unrelated"),
            storage.0.join("journal.sqlite-wal"),
        )
        .unwrap();
        let error = measure(&storage.0.join("journal.sqlite"), &storage.0, Some(3)).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn quota_eviction_targets_strictly_below_the_trigger() {
        let mut usage = DiskUsage {
            stored_bytes: 89,
            journal_free_bytes: 50,
            archive_free_bytes: 1,
        };
        let quota = NonZeroU64::new(100).unwrap();
        assert_eq!(usage.quota_eviction_excess(quota), 0);
        usage.stored_bytes = 90;
        assert_eq!(usage.quota_eviction_excess(quota), 1);
        usage.stored_bytes = 100;
        assert_eq!(usage.quota_eviction_excess(quota), 11);
        assert_eq!(
            usage.quota_eviction_excess(NonZeroU64::new(1).unwrap()),
            100
        );
        usage.stored_bytes = u64::MAX;
        assert_eq!(
            usage.quota_eviction_excess(NonZeroU64::new(u64::MAX).unwrap()),
            1_844_674_407_370_955_162
        );
    }

    #[test]
    fn pressure_considers_quota_and_the_smaller_volume_reserve() {
        let usage = DiskUsage {
            stored_bytes: 90,
            journal_free_bytes: 100,
            archive_free_bytes: 50,
        };
        let rule = RetentionRule {
            max_age: None,
            quota_bytes: NonZeroU64::new(100),
        };
        assert_eq!(usage.pressure(rule, 49), QuotaPressure::EvictionEligible);
        assert_eq!(usage.pressure(rule, 50), QuotaPressure::Throttle);
    }
}
