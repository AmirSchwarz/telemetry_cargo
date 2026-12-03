use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_EXPORT_BYTES: u64 = 2 * 1024 * 1024;
static STAGE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Stage in a private directory on the destination filesystem. Publishing
/// through a hard link gives atomic no-replace semantics without an external
/// helper or a check-then-rename race.
pub struct StagedExport {
    directory: PathBuf,
    destination: PathBuf,
}

impl StagedExport {
    pub fn new(destination: &Path) -> Result<Self, String> {
        let name = destination
            .file_name()
            .ok_or("invalid Parquet output path")?;
        let parent = destination
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .canonicalize()
            .map_err(|_| "Parquet output directory is unavailable")?;
        let destination = parent.join(name);
        match fs::symlink_metadata(&destination) {
            Ok(_) => return Err("Parquet output already exists".into()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return Err("could not check Parquet output path".into()),
        }

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "could not allocate a Parquet staging directory")?
            .as_nanos();
        let mut builder = DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        for _ in 0..8 {
            let count = STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
            let name = format!(
                ".telemetry-export-{}-{timestamp}-{count}",
                std::process::id()
            );
            let directory = parent.join(name);
            match builder.create(&directory) {
                Ok(()) => {
                    return Ok(Self {
                        directory,
                        destination,
                    })
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err("could not allocate a Parquet staging directory".into()),
            }
        }
        Err("could not allocate a Parquet staging directory".into())
    }

    pub fn path(&self) -> PathBuf {
        self.directory.join("export.parquet")
    }

    pub fn publish(self) -> Result<(), String> {
        let path = self.path();
        if !fs::symlink_metadata(&path)
            .map_err(|_| "Parquet worker did not produce an artifact")?
            .file_type()
            .is_file()
        {
            return Err("Parquet staging artifact must be a regular file".into());
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|_| "could not open Parquet staging artifact")?;
        validate_frame(&mut file)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))
                .map_err(|_| "could not protect Parquet output permissions")?;
        }
        file.sync_all()
            .map_err(|_| "could not sync Parquet staging artifact")?;
        drop(file);
        fs::hard_link(&path, &self.destination).map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                "Parquet output already exists".into()
            } else {
                "could not publish Parquet output without replacing an existing file".into()
            }
        })
    }
}

impl Drop for StagedExport {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.path());
        let _ = fs::remove_dir(&self.directory);
    }
}

fn validate_frame(file: &mut File) -> Result<(), String> {
    let len = file
        .metadata()
        .map_err(|_| "could not read Parquet staging metadata")?
        .len();
    if len > MAX_EXPORT_BYTES {
        return Err("Parquet export exceeded its byte limit; narrow the time range".into());
    }
    if len <= 12 {
        return Err("invalid Parquet staging artifact".into());
    }
    let mut leading = [0; 4];
    let mut trailer = [0; 8];
    file.read_exact(&mut leading)
        .and_then(|_| file.seek(SeekFrom::End(-8)))
        .and_then(|_| file.read_exact(&mut trailer))
        .map_err(|_| "could not read Parquet staging artifact")?;
    let footer_len = u32::from_le_bytes(trailer[..4].try_into().expect("fixed footer size"));
    if leading != *b"PAR1"
        || trailer[4..] != *b"PAR1"
        || footer_len == 0
        || u64::from(footer_len) > len - 12
    {
        return Err("invalid Parquet staging artifact".into());
    }
    Ok(())
}
