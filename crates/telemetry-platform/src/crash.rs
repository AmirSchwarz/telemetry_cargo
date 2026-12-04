//! Explicitly consented, local Rust panic and unclean-exit markers.
//!
//! The marker records only a fixed-format state byte. It never uploads data or
//! installs hooks. A Rust panic can be caught, so a panic marker in an unclean
//! session establishes that the hook ran, not what ultimately ended the process.
use std::fmt;
use std::io;
use std::panic::PanicHookInfo;
use std::path::Path;

#[cfg(unix)]
mod unix;

/// Independent opt-in for local crash markers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CrashMarkerConsent {
    #[default]
    Denied,
    Granted,
}

/// Marker state recovered from the previous consented session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreviousExit {
    /// No outstanding marker, including one cleared by a clean shutdown.
    NoMarker,
    /// The prior session started and did not clear its marker.
    AbnormalTermination,
    /// A Rust panic hook ran during a session whose marker was not cleared.
    RustPanicObserved,
    /// The previous record was malformed and yielded no crash conclusion.
    Indeterminate,
}

#[derive(Debug)]
pub enum CrashMarkerError {
    Unsupported,
    PrivateDirectoryRequired,
    InsecureMarker,
    InUse,
    Io(io::Error),
}

impl fmt::Display for CrashMarkerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Unsupported => "crash marker storage is unavailable on this target",
            Self::PrivateDirectoryRequired => "crash marker directory must be private",
            Self::InsecureMarker => "crash marker must be a private regular file with one link",
            Self::InUse => "crash marker is already held by a running session",
            Self::Io(_) => "crash marker storage operation failed",
        })
    }
}

impl std::error::Error for CrashMarkerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for CrashMarkerError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// A host-provided panic hook, typically obtained with `std::panic::take_hook`.
pub type PanicHook = Box<dyn Fn(&PanicHookInfo<'_>) + Send + Sync + 'static>;

/// One consented process session. Explicitly finish or withdraw the session
/// before a clean application exit. Dropping the handle leaves the marker for
/// recovery, including when a panic unwinds past the handle.
pub struct CrashMarker {
    previous_exit: PreviousExit,
    #[cfg(unix)]
    session: unix::Session,
}

impl CrashMarker {
    /// Recover the previous marker and arm the current session on Unix. The
    /// caller supplies a trusted, private application state directory. Denial
    /// returns `Ok(None)` without touching the supplied path.
    pub fn start(
        directory: impl AsRef<Path>,
        consent: CrashMarkerConsent,
    ) -> Result<Option<Self>, CrashMarkerError> {
        if consent == CrashMarkerConsent::Denied {
            return Ok(None);
        }
        #[cfg(unix)]
        {
            let (session, previous_exit) = unix::Session::start(directory.as_ref())?;
            Ok(Some(Self {
                previous_exit,
                session,
            }))
        }
        #[cfg(not(unix))]
        {
            let _ = directory;
            Err(CrashMarkerError::Unsupported)
        }
    }

    pub fn previous_exit(&self) -> PreviousExit {
        self.previous_exit
    }

    /// Return a hook that attempts a marker write before calling the supplied
    /// host hook with its original arguments. The host chooses whether and when
    /// to install this hook. The wrapper retains no active session after
    /// withdrawal or drop, and never examines the panic payload or location.
    pub fn wrap_panic_hook(&self, host: PanicHook) -> PanicHook {
        #[cfg(unix)]
        {
            self.session.wrap_panic_hook(host)
        }
        #[cfg(not(unix))]
        {
            host
        }
    }

    /// Clear the marker and release the process lock on clean shutdown.
    pub fn finish(self) -> Result<(), CrashMarkerError> {
        #[cfg(unix)]
        {
            self.session.clear()
        }
        #[cfg(not(unix))]
        {
            Err(CrashMarkerError::Unsupported)
        }
    }

    /// Stop marker recording and durably clear the retained marker.
    ///
    /// The wrapper still chains to the host hook, even if clearing fails.
    /// Retry clearing with `discard_previous` after a storage failure.
    pub fn withdraw(self) -> Result<(), CrashMarkerError> {
        self.finish()
    }

    /// Clear an old marker without arming a new session. Hosts can call this on
    /// a denied relaunch after consent was revoked outside the prior process.
    /// An absent marker is left absent and a live session is never modified.
    pub fn discard_previous(directory: impl AsRef<Path>) -> Result<(), CrashMarkerError> {
        #[cfg(unix)]
        {
            unix::discard_previous(directory.as_ref())
        }
        #[cfg(not(unix))]
        {
            let _ = directory;
            Err(CrashMarkerError::Unsupported)
        }
    }
}

/// Bounded, locked storage for a pending crash report. The host supplies only
/// privacy-filtered bytes and holds this lock for the lifetime of its session.
#[cfg(unix)]
pub struct CrashReportStore(std::fs::File);

#[cfg(unix)]
impl CrashReportStore {
    const NAME: &'static str = "crash-report.v1";
    const MAX_PAYLOAD_BYTES: usize = 4608;
    const HEADER_BYTES: usize = 8;

    /// Open a report slot in an existing private directory.
    pub fn open(directory: &Path) -> Result<Self, CrashMarkerError> {
        let file = unix::open_locked(directory, Self::NAME, true)?
            .ok_or(CrashMarkerError::InsecureMarker)?;
        std::fs::File::open(directory)?.sync_all()?;
        Ok(Self(file))
    }

    /// Remove any old report without creating a new file.
    pub fn discard(directory: &Path) -> Result<(), CrashMarkerError> {
        if let Some(file) = unix::open_locked(directory, Self::NAME, false)? {
            Self(file).clear()?;
        }
        Ok(())
    }

    /// Return a complete report, or None for an empty or interrupted slot.
    pub fn read(&self) -> io::Result<Option<Vec<u8>>> {
        use std::os::unix::fs::FileExt;
        let size = self.0.metadata()?.len();
        if !(Self::HEADER_BYTES as u64 + 1..=(Self::HEADER_BYTES + Self::MAX_PAYLOAD_BYTES) as u64)
            .contains(&size)
        {
            return Ok(None);
        }
        let mut header = [0; Self::HEADER_BYTES];
        self.0.read_exact_at(&mut header, 0)?;
        let mut length = [0; 4];
        length.copy_from_slice(&header[4..]);
        if &header[..4] != b"TCR1"
            || u64::from(u32::from_le_bytes(length)) != size - Self::HEADER_BYTES as u64
        {
            return Ok(None);
        }
        let mut payload = vec![0; size as usize - Self::HEADER_BYTES];
        self.0
            .read_exact_at(&mut payload, Self::HEADER_BYTES as u64)?;
        Ok(Some(payload))
    }

    /// Persist one bounded payload. A partial write is discarded on recovery.
    pub fn write(&self, payload: &[u8]) -> io::Result<()> {
        use std::os::unix::fs::FileExt;
        if payload.is_empty() || payload.len() > Self::MAX_PAYLOAD_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid crash report length",
            ));
        }
        self.0.set_len(0)?;
        self.0.write_all_at(payload, Self::HEADER_BYTES as u64)?;
        let mut header = [0; Self::HEADER_BYTES];
        header[..4].copy_from_slice(b"TCR1");
        header[4..].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        self.0.write_all_at(&header, 0)?;
        self.0.sync_all()
    }

    /// Durably erase the report while retaining the lock and inode.
    pub fn clear(&self) -> io::Result<()> {
        self.0.set_len(0)?;
        self.0.sync_all()
    }
}
