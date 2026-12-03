use reqwest::blocking::{Client, RequestBuilder, Response};
use reqwest::header::HeaderValue;
use reqwest::{redirect, Method, StatusCode, Url};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_PAGE_BYTES: u64 = 1024 * 1024;
const MAX_MANIFEST_BYTES: u64 = 64 * 1024 * 1024;
const MAX_FILE_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_FILES: usize = 100_000;
const MAX_PAGES: usize = 4096;
const MAX_TOKEN_BYTES: u64 = 8192;
const MANIFEST: &str = "manifest.json";
const LEASE_HEADER: &str = "x-telemetry-archive-lease";
const LEASE_PATH: [&str; 2] = ["sync", "lease"];
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const LEASE_RELEASE_TIMEOUT: Duration = Duration::from_secs(3);

type Result<T> = std::result::Result<T, Box<dyn Error>>;

pub(super) struct Options {
    pub app: String,
    pub endpoint: String,
    pub cache: PathBuf,
    pub token_file: PathBuf,
    pub allow_insecure_loopback: bool,
    pub total_timeout: Option<Duration>,
}

#[derive(Clone, Copy, Default)]
struct Deadline(Option<Instant>);

impl Deadline {
    fn start(timeout: Option<Duration>) -> io::Result<Self> {
        timeout
            .map(|timeout| {
                Instant::now().checked_add(timeout).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "sync time limit is too large")
                })
            })
            .transpose()
            .map(Self)
    }

    fn remaining(self) -> io::Result<Option<Duration>> {
        self.0
            .map(|deadline| {
                deadline
                    .checked_duration_since(Instant::now())
                    .filter(|remaining| !remaining.is_zero())
                    .ok_or_else(|| {
                        io::Error::new(io::ErrorKind::TimedOut, "sync reached its time limit")
                    })
            })
            .transpose()
    }

    fn check(self) -> io::Result<()> {
        self.remaining().map(|_| ())
    }

    fn reader<R: Read>(self, input: R) -> DeadlineReader<R> {
        DeadlineReader {
            deadline: self,
            input,
        }
    }

    fn send(self, request: RequestBuilder) -> Result<Response> {
        let request = match self.remaining()? {
            Some(remaining) => request.timeout(remaining.min(REQUEST_TIMEOUT)),
            None => request,
        };
        let response = request.send();
        if response.is_err() {
            self.check()?;
        }
        Ok(response?)
    }
}

struct DeadlineReader<R> {
    deadline: Deadline,
    input: R,
}

impl<R: Read> Read for DeadlineReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.deadline.check()?;
        let read = self.input.read(buffer);
        self.deadline.check()?;
        read
    }
}

#[derive(Serialize)]
pub(super) struct Outcome {
    pub files: usize,
    pub through_id: i64,
    pub downloaded: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct ArchiveFile {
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

#[derive(Deserialize)]
struct Page {
    app_id: String,
    through_id: i64,
    revision: Option<i64>,
    files: Vec<ArchiveFile>,
    next_after: Option<i64>,
}

#[derive(Clone, Copy)]
struct Snapshot {
    through_id: i64,
    revision: Option<i64>,
}

#[derive(Deserialize)]
struct LeaseResponse {
    token: String,
    through_id: i64,
    revision: i64,
    expires_at_unix_ms: i64,
}

struct Lease {
    header: HeaderValue,
    snapshot: Snapshot,
}

struct ArchiveClient<'a> {
    client: &'a Client,
    endpoint: &'a Url,
    token: &'a str,
    app: &'a str,
    deadline: Deadline,
    lease: Option<Lease>,
}

impl<'a> ArchiveClient<'a> {
    fn acquire(
        client: &'a Client,
        endpoint: &'a Url,
        token: &'a str,
        app: &'a str,
        deadline: Deadline,
    ) -> Result<Self> {
        let mut archive = Self {
            client,
            endpoint,
            token,
            app,
            deadline,
            lease: None,
        };
        let response = deadline.send(archive.request(Method::POST, LEASE_PATH))?;
        if matches!(
            response.status(),
            StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
        ) {
            return Ok(archive);
        }
        // Read a complete lease receipt before checking the local clock
        // again. If the receipt arrived at the cutoff, Drop still owns a
        // token to release.
        let decoded = decode(checked(response)?, MAX_TOKEN_BYTES);
        if decoded.is_err() {
            deadline.check()?;
        }
        let lease: LeaseResponse = decoded.map_err(|_| "invalid archive lease response")?;
        if lease.token.len() != 64
            || !lease
                .token
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            || lease.through_id < 0
            || lease.revision < 0
            || lease.expires_at_unix_ms <= 0
        {
            return Err("invalid archive lease metadata".into());
        }
        let mut header =
            HeaderValue::from_str(&lease.token).map_err(|_| "invalid archive lease token")?;
        header.set_sensitive(true);
        archive.lease = Some(Lease {
            header,
            snapshot: Snapshot {
                through_id: lease.through_id,
                revision: Some(lease.revision),
            },
        });
        deadline.check()?;
        Ok(archive)
    }

    fn request<'b>(
        &self,
        method: Method,
        path: impl IntoIterator<Item = &'b str>,
    ) -> RequestBuilder {
        let mut url = api_url(self.endpoint, path);
        url.query_pairs_mut().append_pair("app", self.app);
        let mut request = self.client.request(method, url).bearer_auth(self.token);
        if let Some(lease) = &self.lease {
            request = request.header(LEASE_HEADER, lease.header.clone());
        }
        request
    }
}

impl Drop for ArchiveClient<'_> {
    fn drop(&mut self) {
        if self.lease.is_some() {
            // Cleanup has an independent budget even if the work deadline
            // expired. The server still expires the lease if cleanup fails.
            let _ = self
                .request(Method::DELETE, LEASE_PATH)
                .timeout(LEASE_RELEASE_TIMEOUT)
                .send();
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    endpoint: String,
    app_id: String,
    through_id: i64,
    files: Vec<ArchiveFile>,
}

pub(super) struct ScopedClient {
    pub endpoint: Url,
    pub token: String,
    pub client: Client,
}

impl ScopedClient {
    pub(super) fn open(
        input: &str,
        token_file: &Path,
        allow_insecure_loopback: bool,
        timeout: Duration,
    ) -> Result<Self> {
        let endpoint = endpoint(input, allow_insecure_loopback)?;
        let token_bytes = read_bounded(File::open(token_file)?, MAX_TOKEN_BYTES)?;
        let token = std::str::from_utf8(&token_bytes)?.trim_end_matches(['\r', '\n']);
        if token.is_empty() || !token.bytes().all(|byte| matches!(byte, b'!'..=b'~')) {
            return Err("invalid analysis token file".into());
        }
        let client = Client::builder()
            .redirect(redirect::Policy::none())
            .no_proxy()
            .no_gzip()
            .connect_timeout(timeout.min(Duration::from_secs(10)))
            .timeout(timeout)
            .build()?;
        Ok(Self {
            endpoint,
            token: token.to_owned(),
            client,
        })
    }
}

pub(super) fn run(options: Options) -> Result<Outcome> {
    let deadline = Deadline::start(options.total_timeout)?;
    telemetry_schema::validate_id(&options.app)?;
    let scoped = ScopedClient::open(
        &options.endpoint,
        &options.token_file,
        options.allow_insecure_loopback,
        REQUEST_TIMEOUT,
    )?;

    deadline.check()?;
    prepare_cache(&options.cache)?;
    deadline.check()?;
    let lock = open_cache_lock(&options.cache)?;
    lock.try_lock()
        .map_err(|_| "cache is already locked or cannot be locked")?;

    let mut manifest = open_manifest(&options.cache, &scoped.endpoint, &options.app, deadline)?;
    let previous = std::mem::take(&mut manifest.files);
    let archive = ArchiveClient::acquire(
        &scoped.client,
        &scoped.endpoint,
        &scoped.token,
        &options.app,
        deadline,
    )?;
    let snapshot = fetch_pages(&archive, &mut manifest)?;
    for file in &manifest.files {
        deadline.check()?;
        if let Ok(index) = previous.binary_search_by_key(&file.id, |old| old.id) {
            if previous[index] != *file {
                return Err("server changed metadata for an immutable archive ID; use a fresh cache after a database restore".into());
            }
        }
    }

    let mut downloaded = 0;
    for file in &manifest.files {
        deadline.check()?;
        let path = options.cache.join(&file.name);
        if verify_cached(&path, file, deadline)? {
            continue;
        }
        let id = file.id.to_string();
        let request = archive.request(Method::GET, ["files", &id]);
        let response = checked(deadline.send(request)?)?;
        fetch_file(response, &options.cache, &path, file, deadline)?;
        downloaded += 1;
    }

    if snapshot.revision.is_some() {
        let confirmation = fetch_page(&archive, snapshot.through_id, Some(snapshot))?;
        if !confirmation.files.is_empty() || confirmation.next_after.is_some() {
            return Err("invalid archive snapshot confirmation".into());
        }
    }
    deadline.check()?;
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
    if manifest_bytes.len() as u64 > MAX_MANIFEST_BYTES {
        return Err("cache manifest exceeds size limit".into());
    }
    deadline.check()?;
    let (stage, mut output) = Stage::create(&options.cache)?;
    for chunk in manifest_bytes.chunks(64 * 1024) {
        deadline.check()?;
        output.write_all(chunk)?;
    }
    deadline.check()?;
    output.sync_all()?;
    drop(output);
    deadline.check()?;
    stage.publish(&options.cache.join(MANIFEST))?;
    sync_directory(&options.cache)?;

    Ok(Outcome {
        files: manifest.files.len(),
        through_id: snapshot.through_id,
        downloaded,
    })
}

fn prepare_cache(path: &Path) -> Result<()> {
    // Drop trailing separators and optional dot components before lstat;
    // a trailing slash otherwise follows a symbolic link on Unix.
    let path: PathBuf = path.components().collect();
    let mut directory = fs::DirBuilder::new();
    directory.recursive(true);
    #[cfg(unix)]
    directory.mode(0o700);
    // Inspect an existing path without following its final component.
    match fs::symlink_metadata(&path) {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => directory.create(&path)?,
        Err(error) => return Err(error.into()),
    }
    let metadata = fs::symlink_metadata(&path)?;
    if !metadata.is_dir() {
        return Err("cache path must be a directory and must not be a symbolic link".into());
    }
    #[cfg(unix)]
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err("cache directory must be private (mode 0700)".into());
    }
    Ok(())
}

fn open_cache_lock(cache: &Path) -> Result<File> {
    let path = cache.join(".sync.lock");
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    match open_private(&mut options, &path) {
        Ok(lock) => Ok(lock),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.is_file() {
                return Err("cache lock must be a regular file".into());
            }
            #[cfg(unix)]
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err("cache lock must be private (mode 0600)".into());
            }
            Ok(options.create_new(false).open(path)?)
        }
        Err(error) => Err(error.into()),
    }
}

fn open_private(options: &mut OpenOptions, path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    options.mode(0o600);
    options.open(path)
}

fn endpoint(input: &str, allow_insecure_loopback: bool) -> Result<Url> {
    let mut url = Url::parse(input).map_err(|_| "invalid endpoint URL")?;
    let loopback = url.host_str().is_some_and(|host| {
        host.trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
    });
    let valid_transport =
        url.scheme() == "https" || (url.scheme() == "http" && allow_insecure_loopback && loopback);
    if !valid_transport
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("endpoint must be an HTTPS base URL without credentials, query, or fragment; HTTP requires literal loopback and explicit opt-in".into());
    }

    url.path_segments_mut()
        .map_err(|_| "invalid endpoint path")?
        .pop_if_empty();
    Ok(url)
}

pub(super) fn api_url<'a>(endpoint: &Url, tail: impl IntoIterator<Item = &'a str>) -> Url {
    let mut url = endpoint.clone();
    url.path_segments_mut()
        .expect("validated base endpoint")
        .pop_if_empty()
        .extend(["api", "v1"])
        .extend(tail);
    url
}

pub(super) fn read_bounded(input: impl Read, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    input.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err("input exceeds size limit".into());
    }
    Ok(bytes)
}

fn decode<T: DeserializeOwned>(input: impl Read, limit: u64) -> Result<T> {
    serde_json::from_slice(&read_bounded(input, limit)?).map_err(|_| "invalid manifest JSON".into())
}

fn checked(response: Response) -> Result<Response> {
    if response.status() == StatusCode::CONFLICT {
        return Err("archive snapshot changed (HTTP 409); retry sync".into());
    }
    if response.status() != StatusCode::OK {
        return Err(format!("archive API returned HTTP {}", response.status().as_u16()).into());
    }
    Ok(response)
}

fn open_manifest(cache: &Path, endpoint: &Url, app: &str, deadline: Deadline) -> Result<Manifest> {
    deadline.check()?;
    let manifest: Manifest = match File::open(cache.join(MANIFEST)) {
        Ok(file) => decode(deadline.reader(file), MAX_MANIFEST_BYTES)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(Manifest {
                endpoint: endpoint.to_string(),
                app_id: app.to_owned(),
                through_id: 0,
                files: Vec::new(),
            });
        }
        Err(error) => return Err(error.into()),
    };
    if manifest.endpoint != endpoint.as_str() || manifest.app_id != app {
        return Err("cache is bound to another endpoint or application".into());
    }
    if manifest.through_id < 0 || manifest.files.len() > MAX_FILES {
        return Err("invalid cache snapshot bounds".into());
    }
    let last = validate_files(&manifest.files, app, 0, manifest.through_id, deadline)?;
    if last != manifest.through_id {
        return Err("incomplete cache snapshot".into());
    }
    Ok(manifest)
}

fn fetch_page(archive: &ArchiveClient<'_>, after: i64, snapshot: Option<Snapshot>) -> Result<Page> {
    let mut request = archive
        .request(Method::GET, ["sync", "manifest"])
        .query(&[("after_id", after.to_string()), ("snapshot", "1".into())]);
    if let Some(snapshot) = snapshot {
        request = request.query(&[
            ("through_id", snapshot.through_id.to_string()),
            ("revision", snapshot.revision.unwrap_or(0).to_string()),
        ]);
    }
    let response = checked(archive.deadline.send(request)?)?;
    let page: Page = decode(archive.deadline.reader(response), MAX_PAGE_BYTES)?;
    if page.app_id != archive.app
        || page.through_id < after
        || page.revision.is_some_and(|revision| revision < 0)
        || (archive.lease.is_some() && page.revision.is_none())
    {
        return Err("invalid archive manifest snapshot".into());
    }
    if snapshot.is_some_and(|pinned| {
        pinned.through_id != page.through_id
            || pinned.revision.unwrap_or(0) != page.revision.unwrap_or(0)
    }) {
        return Err("archive snapshot changed; retry sync".into());
    }

    Ok(page)
}

fn fetch_pages(archive: &ArchiveClient<'_>, manifest: &mut Manifest) -> Result<Snapshot> {
    let mut after = 0;
    let mut pinned = archive.lease.as_ref().map(|lease| lease.snapshot);
    for _ in 0..MAX_PAGES {
        let page = fetch_page(archive, after, pinned)?;
        let snapshot = *pinned.get_or_insert(Snapshot {
            through_id: page.through_id,
            revision: page.revision,
        });
        if manifest.files.len() + page.files.len() > MAX_FILES {
            return Err("archive manifest exceeds file limit".into());
        }
        let last = validate_files(
            &page.files,
            &manifest.app_id,
            after,
            snapshot.through_id,
            archive.deadline,
        )?;
        match page.next_after {
            Some(next) if next == last && next > after && next < snapshot.through_id => {
                after = next;
                manifest.files.extend(page.files);
            }
            None if snapshot.revision.is_some() || last == snapshot.through_id => {
                // A server snapshot pins the historical high-water mark;
                // local consumers expect the highest active ID, or zero.
                manifest.through_id = last;
                manifest.files.extend(page.files);
                return Ok(snapshot);
            }
            _ => return Err("invalid archive manifest pagination".into()),
        }
    }
    Err("archive manifest exceeds page limit".into())
}

fn validate_files(
    files: &[ArchiveFile],
    app: &str,
    mut after: i64,
    through: i64,
    deadline: Deadline,
) -> Result<i64> {
    for file in files {
        deadline.check()?;
        if file.id <= after
            || file.id > through
            || file.app_id != app
            || file.name != format!("archive-{:020}.parquet", file.id)
            || !matches!(file.signal.as_str(), "logs" | "metrics" | "traces")
            || file.row_count <= 0
            || file.min_received_at_unix_ms > file.max_received_at_unix_ms
            || !(1..=MAX_FILE_BYTES).contains(&file.byte_size)
            || file.blake3.len() != 64
            || !file
                .blake3
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err("invalid archive manifest file entry".into());
        }
        after = file.id;
    }
    Ok(after)
}

fn verify_cached(path: &Path, expected: &ArchiveFile, deadline: Deadline) -> Result<bool> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    if metadata.is_symlink() {
        return Err("cache contains a symbolic link at an archive path".into());
    }
    if !metadata.is_file() || metadata.len() != expected.byte_size {
        return Ok(false);
    }
    let mut hash = blake3::Hasher::new();
    let size = io::copy(
        &mut deadline.reader(File::open(path)?.take(expected.byte_size + 1)),
        &mut hash,
    )?;
    Ok(size == expected.byte_size && hash.finalize().to_hex().as_str() == expected.blake3)
}

fn fetch_file(
    response: Response,
    cache: &Path,
    path: &Path,
    expected: &ArchiveFile,
    deadline: Deadline,
) -> Result<()> {
    deadline.check()?;
    if response
        .content_length()
        .is_some_and(|size| size != expected.byte_size)
    {
        return Err("archive Content-Length differs from manifest".into());
    }
    let (stage, mut output) = Stage::create(cache)?;
    let mut body = deadline.reader(response.take(expected.byte_size + 1));
    let mut hash = blake3::Hasher::new();
    let mut buffer = [0; 64 * 1024];
    let mut size = 0_u64;
    loop {
        let count = body.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        size += count as u64;
        if size > expected.byte_size {
            return Err("archive exceeds manifest size".into());
        }
        output.write_all(&buffer[..count])?;
        hash.update(&buffer[..count]);
    }
    if size != expected.byte_size || hash.finalize().to_hex().as_str() != expected.blake3 {
        return Err("archive size or BLAKE3 checksum differs from manifest".into());
    }
    deadline.check()?;
    output.sync_all()?;
    drop(output);
    deadline.check()?;
    stage.publish(path)?;
    sync_directory(cache)
}

struct Stage(PathBuf);

impl Stage {
    fn create(cache: &Path) -> Result<(Self, File)> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = cache.join(format!(
            ".sync-{}-{timestamp}-{sequence}.tmp",
            std::process::id()
        ));
        let file = open_private(OpenOptions::new().write(true).create_new(true), &path)?;
        Ok((Self(path), file))
    }

    fn publish(&self, destination: &Path) -> Result<()> {
        fs::rename(&self.0, destination)?;
        Ok(())
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn sync_directory(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;
    use std::thread;

    const ACQUIRE: &str = "POST /api/v1/sync/lease?app=example.app";
    const RELEASE: &str = "DELETE /api/v1/sync/lease?app=example.app";
    const TEST_LEASE: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn endpoint_credentials_and_non_loopback_plaintext_are_rejected() {
        for input in [
            "https://user:password@example.com",
            "https://example.com?token=secret",
            "https://example.com#fragment",
            "http://example.com",
            "http://localhost",
        ] {
            assert!(endpoint(input, true).is_err());
        }
        assert!(endpoint("http://127.0.0.1:8080", false).is_err());
        assert!(endpoint("http://[::1]:8080", true).is_ok());
        let url = endpoint("https://example.com/prefix/", false).unwrap();
        assert_eq!(
            api_url(&url, ["sync", "manifest"]).as_str(),
            "https://example.com/prefix/api/v1/sync/manifest"
        );
    }

    #[test]
    fn error_listing_uses_fixed_app_bearer_and_cursor_without_redirecting() {
        const CURSOR: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        const ROUTE: &str = "/scope/api/v1/errors?app=example.app&after=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/scope", listener.local_addr().unwrap());
        let cache = std::env::temp_dir().join(format!(
            "telemetryctl-error-page-{}-{}",
            std::process::id(),
            listener.local_addr().unwrap().port(),
        ));
        prepare_cache(&cache).unwrap();
        let token_file = cache.join("read-token");
        fs::write(&token_file, "local-test-token\n").unwrap();
        let fingerprint = "b".repeat(64);
        let response = serde_json::json!({
            "errors": [{
                "fingerprint": fingerprint, "status": "new", "highest_severity": "error",
                "count": 1, "first_occurred_at_unix_ms": 1,
                "last_occurred_at_unix_ms": 2, "last_received_at_unix_ms": 2
            }],
            "next_after": null
        });
        let bytes = serde_json::to_vec(&response).unwrap();
        let server = thread::spawn(move || {
            serve(
                listener,
                None,
                [
                    (ROUTE, 200, bytes),
                    (ROUTE, 302, b"private fixture payload".to_vec()),
                ],
            );
        });
        let actual = crate::errors::fetch(
            &base,
            "example.app",
            &token_file,
            true,
            Some(&CURSOR.to_ascii_uppercase()),
        )
        .unwrap();
        let json = serde_json::to_value(actual).unwrap();
        assert_eq!(json, response);
        let failure = crate::errors::fetch(&base, "example.app", &token_file, true, Some(CURSOR))
            .err()
            .expect("redirect status is not a successful error page")
            .to_string();
        assert!(failure.contains("302"));
        assert!(!failure.contains("private fixture") && !failure.contains("local-test-token"));
        server.join().unwrap();
        fs::remove_dir_all(cache).unwrap();
    }

    #[test]
    fn manifest_rejects_cross_app_paths_and_nonmonotonic_ids() {
        let mut file = archive(1, b"bytes");
        file.name = "../archive-00000000000000000001.parquet".into();
        assert!(validate_files(&[file], "example.app", 0, 1, Deadline::default()).is_err());
        let file = archive(1, b"bytes");
        assert!(validate_files(
            std::slice::from_ref(&file),
            "other.app",
            0,
            1,
            Deadline::default()
        )
        .is_err());
        assert!(validate_files(
            &[file.clone(), file],
            "example.app",
            0,
            1,
            Deadline::default()
        )
        .is_err());
    }

    #[cfg(unix)]
    #[test]
    fn cache_directories_and_published_files_are_private() {
        let root = std::env::temp_dir().join(format!(
            "telemetryctl-mode-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let cache = root.join("cache");
        prepare_cache(&cache).unwrap();
        assert_eq!(
            fs::metadata(&cache).unwrap().permissions().mode() & 0o777,
            0o700
        );

        let lock = open_cache_lock(&cache).unwrap();
        assert_eq!(lock.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        drop(lock);
        let (stage, file) = Stage::create(&cache).unwrap();
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        drop(file);
        let final_path = cache.join(MANIFEST);
        stage.publish(&final_path).unwrap();
        assert_eq!(
            fs::metadata(final_path).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let link = root.join("symlink");
        std::os::unix::fs::symlink(&cache, &link).unwrap();
        assert!(prepare_cache(&link).is_err());
        assert!(prepare_cache(&link.join(".")).is_err());
        assert!(prepare_cache(&link.join("")).is_err());
        fs::set_permissions(&cache, fs::Permissions::from_mode(0o750)).unwrap();
        assert!(prepare_cache(&cache).is_err());

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn sync_pins_pages_repairs_cache_and_preserves_manifest_on_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = "example.app";
        let cache = std::env::temp_dir().join(format!(
            "telemetryctl-{}-{}",
            std::process::id(),
            listener.local_addr().unwrap().port()
        ));
        prepare_cache(&cache).unwrap();
        let token_file = cache.join("read-token");
        fs::write(&token_file, "local-test-token\n").unwrap();
        let options = || Options {
            app: app.into(),
            endpoint: base.clone(),
            cache: cache.clone(),
            token_file: token_file.clone(),
            allow_insecure_loopback: true,
            total_timeout: None,
        };
        let one = archive(1, b"one");
        let two = archive(2, b"two");
        let three = archive(3, b"expected");
        let server = thread::spawn(move || {
            serve(
                listener,
                None,
                [
                    (ACQUIRE, 404, Vec::new()),
                    (
                        "/api/v1/sync/manifest?app=example.app&after_id=0&snapshot=1",
                        200,
                        page(2, std::slice::from_ref(&one), Some(1), None),
                    ),
                    (
                        "/api/v1/sync/manifest?app=example.app&after_id=1&snapshot=1&through_id=2&revision=0",
                        200,
                        page(2, std::slice::from_ref(&two), None, None),
                    ),
                    ("/api/v1/files/1?app=example.app", 200, b"one".to_vec()),
                    ("/api/v1/files/2?app=example.app", 200, b"two".to_vec()),
                    (ACQUIRE, 405, Vec::new()),
                    (
                        "/api/v1/sync/manifest?app=example.app&after_id=0&snapshot=1",
                        200,
                        page(2, &[one.clone(), two.clone()], None, None),
                    ),
                    ("/api/v1/files/1?app=example.app", 200, b"one".to_vec()),
                    (ACQUIRE, 404, Vec::new()),
                    (
                        "/api/v1/sync/manifest?app=example.app&after_id=0&snapshot=1",
                        200,
                        page(3, &[one, two, three], None, None),
                    ),
                    ("/api/v1/files/3?app=example.app", 200, b"corrupt!".to_vec()),
                    (ACQUIRE, 404, Vec::new()),
                    (
                        "/api/v1/sync/manifest?app=example.app&after_id=0&snapshot=1",
                        400,
                        Vec::new(),
                    ),
                ],
            );
        });

        let first = run(options()).unwrap();
        assert_eq!((first.files, first.through_id, first.downloaded), (2, 2, 2));
        let cached = cache.join("archive-00000000000000000001.parquet");
        #[cfg(unix)]
        assert_eq!(
            fs::metadata(&cached).unwrap().permissions().mode() & 0o777,
            0o600
        );
        fs::write(&cached, "bad").unwrap();
        let repaired = run(options()).unwrap();
        assert_eq!(
            (repaired.files, repaired.through_id, repaired.downloaded),
            (2, 2, 1)
        );
        assert_eq!(fs::read(cached).unwrap(), b"one");

        let previous = fs::read(cache.join(MANIFEST)).unwrap();
        let error = run(options()).err().unwrap().to_string();
        assert!(error.contains("checksum"));
        assert_eq!(fs::read(cache.join(MANIFEST)).unwrap(), previous);
        assert!(!cache.join("archive-00000000000000000003.parquet").exists());
        let error = run(options()).err().unwrap().to_string();
        assert!(error.contains("HTTP 400"));
        assert_eq!(fs::read(cache.join(MANIFEST)).unwrap(), previous);

        server.join().unwrap();
        fs::remove_dir_all(cache).unwrap();
    }

    #[test]
    fn retirement_removes_query_paths_only_after_revision_confirmation() {
        const START: &str = "/api/v1/sync/manifest?app=example.app&after_id=0&snapshot=1";
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let cache = std::env::temp_dir().join(format!(
            "telemetryctl-retention-{}-{}",
            std::process::id(),
            listener.local_addr().unwrap().port()
        ));
        prepare_cache(&cache).unwrap();
        let token_file = cache.join("read-token");
        fs::write(&token_file, "local-test-token").unwrap();
        let options = || Options {
            app: "example.app".into(),
            endpoint: base.clone(),
            cache: cache.clone(),
            token_file: token_file.clone(),
            allow_insecure_loopback: true,
            total_timeout: None,
        };
        let one = archive(1, b"one");
        let six = archive(6, b"six");
        let server = thread::spawn(move || {
            serve(listener, None, [
                (ACQUIRE, 404, Vec::new()),
                (START, 200, page(12, &[one.clone(), six.clone()], None, Some(3))),
                ("/api/v1/files/1?app=example.app", 200, b"one".to_vec()),
                ("/api/v1/files/6?app=example.app", 200, b"six".to_vec()),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=12&snapshot=1&through_id=12&revision=3",
                    200,
                    page(12, &[], None, Some(3))
                ),
                (ACQUIRE, 404, Vec::new()),
                (START, 200, page(12, &[one], Some(1), Some(3))),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=1&snapshot=1&through_id=12&revision=3",
                    409,
                    Vec::new()
                ),
                (ACQUIRE, 404, Vec::new()),
                (START, 200, page(12, &[archive(6, b"new")], None, Some(4))),
                (ACQUIRE, 404, Vec::new()),
                (START, 200, page(12, &[six], None, Some(4))),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=12&snapshot=1&through_id=12&revision=4",
                    200,
                    page(12, &[], None, Some(4))
                ),
                (ACQUIRE, 404, Vec::new()),
                (START, 200, page(12, &[], None, Some(5))),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=12&snapshot=1&through_id=12&revision=5",
                    409,
                    Vec::new()
                ),
                (ACQUIRE, 404, Vec::new()),
                (START, 200, page(12, &[], None, Some(6))),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=12&snapshot=1&through_id=12&revision=6",
                    200,
                    page(12, &[], None, Some(6))
                ),
            ]);
        });

        let manifest_path = cache.join(MANIFEST);
        let first = run(options()).unwrap();
        assert_eq!(
            (first.files, first.through_id, first.downloaded),
            (2, 12, 2)
        );
        let original_manifest = fs::read(&manifest_path).unwrap();

        let error = run(options()).err().unwrap().to_string();
        assert!(error.contains("HTTP 409") && error.contains("retry"));
        assert_eq!(fs::read(&manifest_path).unwrap(), original_manifest);
        let error = run(options()).err().unwrap().to_string();
        assert!(error.contains("immutable archive ID"));
        assert_eq!(fs::read(&manifest_path).unwrap(), original_manifest);
        assert_eq!(
            fs::read(cache.join("archive-00000000000000000006.parquet")).unwrap(),
            b"six"
        );

        let partial = run(options()).unwrap();
        assert_eq!(
            (partial.files, partial.through_id, partial.downloaded),
            (1, 12, 0)
        );
        let previous = fs::read(&manifest_path).unwrap();
        let manifest: Manifest = serde_json::from_slice(&previous).unwrap();
        assert_eq!(manifest.through_id, 6);
        assert_eq!(
            manifest
                .files
                .iter()
                .map(|file| file.id)
                .collect::<Vec<_>>(),
            [6]
        );

        let error = run(options()).err().unwrap().to_string();
        assert!(error.contains("HTTP 409"));
        assert_eq!(fs::read(&manifest_path).unwrap(), previous);

        let retired = run(options()).unwrap();
        assert_eq!(
            (retired.files, retired.through_id, retired.downloaded),
            (0, 12, 0)
        );
        let manifest: Manifest =
            decode(File::open(&manifest_path).unwrap(), MAX_MANIFEST_BYTES).unwrap();
        assert!(manifest.files.is_empty());
        assert_eq!(manifest.through_id, 0);
        assert!(cache.join("archive-00000000000000000001.parquet").exists());
        assert!(cache.join("archive-00000000000000000006.parquet").exists());

        server.join().unwrap();
        fs::remove_dir_all(cache).unwrap();
    }

    #[test]
    fn leased_sync_keeps_predecessor_until_next_successful_snapshot() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let cache = std::env::temp_dir().join(format!(
            "telemetryctl-lease-{}-{}",
            std::process::id(),
            listener.local_addr().unwrap().port()
        ));
        prepare_cache(&cache).unwrap();
        let token_file = cache.join("read-token");
        fs::write(&token_file, "local-test-token").unwrap();
        let options = || Options {
            app: "example.app".into(),
            endpoint: base.clone(),
            cache: cache.clone(),
            token_file: token_file.clone(),
            allow_insecure_loopback: true,
            total_timeout: None,
        };
        let acquired = |revision| {
            serde_json::to_vec(&serde_json::json!({
                "token": TEST_LEASE,
                "through_id": 12,
                "revision": revision,
                "expires_at_unix_ms": 1_800_000_000_000i64,
            }))
            .unwrap()
        };
        let server = thread::spawn(move || {
            serve(listener, Some(TEST_LEASE), [
                (ACQUIRE, 200, acquired(3)),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=0&snapshot=1&through_id=12&revision=3",
                    200,
                    page(12, &[archive(6, b"six")], None, Some(3))
                ),
                ("/api/v1/files/6?app=example.app", 200, b"six".to_vec()),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=12&snapshot=1&through_id=12&revision=3",
                    200,
                    page(12, &[], None, Some(3))
                ),
                (RELEASE, 204, Vec::new()),
                // Rate limiting must not bypass leasing via the optimistic path.
                (ACQUIRE, 429, Vec::new()),
                (ACQUIRE, 200, acquired(4)),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=0&snapshot=1&through_id=12&revision=4",
                    200,
                    page(12, &[], None, Some(4))
                ),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=12&snapshot=1&through_id=12&revision=4",
                    409,
                    Vec::new()
                ),
                (RELEASE, 204, Vec::new()),
                (ACQUIRE, 200, acquired(5)),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=0&snapshot=1&through_id=12&revision=5",
                    200,
                    page(12, &[], None, Some(5))
                ),
                (
                    "/api/v1/sync/manifest?app=example.app&after_id=12&snapshot=1&through_id=12&revision=5",
                    200,
                    page(12, &[], None, Some(5))
                ),
                (RELEASE, 204, Vec::new()),
            ]);
        });

        let first = run(options()).unwrap();
        assert_eq!(
            (first.files, first.through_id, first.downloaded),
            (1, 12, 1)
        );
        let manifest_path = cache.join(MANIFEST);
        let previous = fs::read(&manifest_path).unwrap();
        let manifest: Manifest = serde_json::from_slice(&previous).unwrap();
        assert_eq!(manifest.through_id, 6);
        for status in ["429", "409"] {
            let error = run(options()).err().unwrap().to_string();
            assert!(error.contains(status));
            assert!(!error.contains(TEST_LEASE));
            assert_eq!(fs::read(&manifest_path).unwrap(), previous);
        }
        let retired = run(options()).unwrap();
        assert_eq!(
            (retired.files, retired.through_id, retired.downloaded),
            (0, 12, 0)
        );
        let manifest: Manifest =
            decode(File::open(&manifest_path).unwrap(), MAX_MANIFEST_BYTES).unwrap();
        assert!(manifest.files.is_empty());
        assert_eq!(manifest.through_id, 0);
        assert!(cache.join("archive-00000000000000000006.parquet").exists());

        server.join().unwrap();
        fs::remove_dir_all(cache).unwrap();
    }

    #[test]
    fn total_deadline_releases_lease_and_keeps_committed_cache_when_body_stalls() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/", listener.local_addr().unwrap());
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let cache = std::env::temp_dir().join(format!(
            "telemetryctl-budget-{}-{nonce}",
            std::process::id()
        ));
        prepare_cache(&cache).unwrap();
        let token_file = cache.join("token");
        fs::write(&token_file, b"local-test-token").unwrap();
        let committed = serde_json::to_vec(&Manifest {
            endpoint: base.clone(),
            app_id: "example.app".into(),
            through_id: 0,
            files: Vec::new(),
        })
        .unwrap();
        fs::write(cache.join(MANIFEST), &committed).unwrap();

        let server = thread::spawn(move || {
            let body = b"synthetic archive";
            let archive = archive(6, body);
            let acquired = serde_json::to_vec(&serde_json::json!({
                "token": TEST_LEASE,
                "through_id": 6,
                "revision": 1,
                "expires_at_unix_ms": 1000
            }))
            .unwrap();
            serve(
                listener.try_clone().unwrap(),
                Some(TEST_LEASE),
                [
                    (ACQUIRE, 200, acquired),
                    (
                        "/api/v1/sync/manifest?app=example.app&after_id=0&snapshot=1&through_id=6&revision=1",
                        200,
                        page(6, &[archive], None, Some(1)),
                    ),
                ],
            );
            let mut stalled = accept_request(
                &listener,
                "/api/v1/files/6?app=example.app",
                Some(TEST_LEASE),
            );
            write!(
                stalled,
                "HTTP/1.1 200 Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .unwrap();
            stalled.write_all(&body[..1]).unwrap();
            // The archive response remains open while the cleanup request
            // arrives on a separate connection.
            serve(listener, Some(TEST_LEASE), [(RELEASE, 204, Vec::new())]);
            drop(stalled);
        });

        let start = Instant::now();
        let error = run(Options {
            app: "example.app".into(),
            endpoint: base,
            cache: cache.clone(),
            token_file,
            allow_insecure_loopback: true,
            total_timeout: Some(Duration::from_millis(750)),
        })
        .err()
        .expect("stalled response must time out");
        assert!(
            error.to_string().contains("sync reached its time limit"),
            "{error}"
        );
        assert!(start.elapsed() < Duration::from_secs(4));
        server.join().unwrap();
        assert_eq!(fs::read(cache.join(MANIFEST)).unwrap(), committed);
        assert!(!cache.join("archive-00000000000000000006.parquet").exists());
        assert!(!fs::read_dir(&cache).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".sync-")
        }));
        fs::remove_dir_all(cache).unwrap();
    }

    fn archive(id: i64, data: &[u8]) -> ArchiveFile {
        ArchiveFile {
            id,
            name: format!("archive-{id:020}.parquet"),
            app_id: "example.app".into(),
            signal: "logs".into(),
            row_count: 1,
            min_received_at_unix_ms: 100,
            max_received_at_unix_ms: 100,
            byte_size: data.len() as u64,
            blake3: blake3::hash(data).to_hex().to_string(),
        }
    }

    fn page(
        through: i64,
        files: &[ArchiveFile],
        next_after: Option<i64>,
        revision: Option<i64>,
    ) -> Vec<u8> {
        let mut response = serde_json::json!({
            "app_id": "example.app",
            "through_id": through,
            "files": files,
            "next_after": next_after,
        });
        if let Some(revision) = revision {
            response["revision"] = revision.into();
        }
        serde_json::to_vec(&response).unwrap()
    }

    fn serve(
        listener: TcpListener,
        expected_lease: Option<&str>,
        responses: impl IntoIterator<Item = (&'static str, u16, Vec<u8>)>,
    ) {
        for (path, status, body) in responses {
            let mut socket = accept_request(&listener, path, expected_lease);
            write!(
                socket,
                "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .unwrap();
            socket.write_all(&body).unwrap();
        }
    }

    fn accept_request(
        listener: &TcpListener,
        path: &str,
        expected_lease: Option<&str>,
    ) -> std::net::TcpStream {
        listener.set_nonblocking(true).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("missing request for {path}: {error}"),
            }
        };
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut reader = BufReader::new(&socket);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let (method, path) = path.split_once(' ').unwrap_or(("GET", path));
        assert_eq!(line.trim_end(), format!("{method} {path} HTTP/1.1"));
        let mut authorization = false;
        let mut lease = None;
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            authorization |= line
                .trim_end()
                .eq_ignore_ascii_case("authorization: Bearer local-test-token");
            if let Some((name, value)) = line.split_once(':') {
                if name.eq_ignore_ascii_case(LEASE_HEADER) {
                    lease = Some(value.trim().to_owned());
                }
            }
        }
        assert!(authorization);
        assert_eq!(
            lease.as_deref(),
            expected_lease.filter(|_| method != "POST")
        );
        socket
    }
}
