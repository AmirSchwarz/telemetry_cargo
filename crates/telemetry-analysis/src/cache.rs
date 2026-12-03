use crate::Options;
use serde::Deserialize;
use std::fs::{self, File, TryLockError};
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::time::Instant;

const MAX_MANIFEST_BYTES: u64 = 64 * 1024 * 1024;
const MAX_MANIFEST_FILES: usize = 100_000;
const MAX_QUERY_FILES: usize = 256;
const MAX_QUERY_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Deserialize)]
struct Manifest {
    app_id: String,
    through_id: i64,
    files: Vec<Archive>,
}

#[derive(Deserialize)]
struct Archive {
    id: i64,
    name: String,
    app_id: String,
    signal: String,
    row_count: i64,
    min_received_at_unix_ms: i64,
    max_received_at_unix_ms: i64,
    byte_size: u64,
    blake3: String,
}

pub struct VerifiedCache {
    pub through_id: i64,
    pub paths: Vec<PathBuf>,
    _lock: File,
}

impl VerifiedCache {
    pub fn open(options: &Options, deadline: Instant) -> Result<Self, String> {
        let root = options
            .cache
            .canonicalize()
            .map_err(|_| "cache directory is unavailable")?;
        let lock = regular(&root.join(".sync.lock"))?;
        match lock.try_lock_shared() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err("cache synchronization is active".into()),
            Err(TryLockError::Error(_)) => return Err("cache lock is unavailable".into()),
        }
        let manifest = read_manifest(&root)?;
        if manifest.app_id != options.app
            || manifest.through_id < 0
            || manifest.files.len() > MAX_MANIFEST_FILES
        {
            return Err("cache manifest app or snapshot is invalid".into());
        }

        let mut last_id = 0;
        let mut selected = Vec::new();
        let mut bytes = 0u64;
        for archive in &manifest.files {
            if archive.id <= last_id
                || archive.id > manifest.through_id
                || archive.name != format!("archive-{:020}.parquet", archive.id)
                || archive.app_id != options.app
                || !matches!(archive.signal.as_str(), "logs" | "metrics" | "traces")
                || archive.row_count <= 0
                || archive.min_received_at_unix_ms < 0
                || archive.min_received_at_unix_ms > archive.max_received_at_unix_ms
                || archive.byte_size == 0
                || !is_checksum(&archive.blake3)
            {
                return Err("cache contains invalid archive metadata".into());
            }
            last_id = archive.id;
            if (matches!(options.operation, crate::Operation::Performance)
                && archive.signal != "traces")
                || archive.max_received_at_unix_ms < options.from_ms
                || archive.min_received_at_unix_ms >= options.to_ms
            {
                continue;
            }
            bytes = bytes.saturating_add(archive.byte_size);
            if selected.len() >= MAX_QUERY_FILES || bytes > MAX_QUERY_BYTES {
                return Err("analysis file or byte limit exceeded; narrow the time range".into());
            }
            selected.push(archive);
        }
        if manifest.through_id != last_id {
            return Err("cache manifest does not contain its complete snapshot".into());
        }

        let paths = selected
            .into_iter()
            .map(|archive| verify(&root, archive, deadline))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            through_id: manifest.through_id,
            paths,
            _lock: lock,
        })
    }
}

fn read_manifest(root: &Path) -> Result<Manifest, String> {
    let mut bytes = Vec::new();
    regular(&root.join("manifest.json"))?
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "could not read cache manifest")?;
    if bytes.len() as u64 > MAX_MANIFEST_BYTES {
        return Err("cache manifest exceeds the size limit".into());
    }
    serde_json::from_slice(&bytes).map_err(|_| "invalid cache manifest".into())
}

fn regular(path: &Path) -> Result<File, String> {
    if !fs::symlink_metadata(path)
        .map_err(|_| "required cache file is unavailable")?
        .file_type()
        .is_file()
    {
        return Err("cache entry must be a regular file".into());
    }
    File::open(path).map_err(|_| "required cache file could not be opened".into())
}

fn is_checksum(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn verify(root: &Path, archive: &Archive, deadline: Instant) -> Result<PathBuf, String> {
    let path = root.join(&archive.name);
    let file = regular(&path)?;
    if file.metadata().map_err(|_| "archive unavailable")?.len() != archive.byte_size {
        return Err("cached archive length mismatch; resync the cache".into());
    }

    let mut reader = BufReader::new(file.take(archive.byte_size + 1));
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0; 64 * 1024];
    let mut checked = 0;
    loop {
        if Instant::now() >= deadline {
            return Err("cache verification timed out".into());
        }
        let count = reader
            .read(&mut buffer)
            .map_err(|_| "could not verify cached archive")?;
        if count == 0 {
            break;
        }
        checked += count as u64;
        hasher.update(&buffer[..count]);
    }
    if checked != archive.byte_size || hasher.finalize().to_hex().as_str() != archive.blake3 {
        return Err("cached archive checksum mismatch; resync the cache".into());
    }
    Ok(path)
}
