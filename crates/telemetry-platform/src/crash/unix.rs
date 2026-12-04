use super::{CrashMarkerError, PanicHook, PreviousExit};
use std::fs::{self, File, Metadata, OpenOptions, TryLockError};
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::sync::{Arc, Mutex};

const NAME: &str = "crash-marker.v1";
const RUNNING: [u8; 5] = *b"TCM1R";
const PANICKED: [u8; 5] = *b"TCM1P";

pub(super) struct Session {
    marker: Arc<Mutex<Option<File>>>,
}

impl Session {
    pub(super) fn start(directory: &Path) -> Result<(Self, PreviousExit), CrashMarkerError> {
        let marker = open_locked(directory, NAME, true)?.ok_or(CrashMarkerError::InsecureMarker)?;
        let previous = read_previous(&marker)?;
        marker.write_all_at(&RUNNING, 0)?;
        marker.set_len(RUNNING.len() as u64)?;
        marker.sync_all()?;
        File::open(directory)?.sync_all()?;
        Ok((
            Self {
                marker: Arc::new(Mutex::new(Some(marker))),
            },
            previous,
        ))
    }

    pub(super) fn wrap_panic_hook(&self, host: PanicHook) -> PanicHook {
        let marker = Arc::downgrade(&self.marker);
        Box::new(move |info| {
            if let Some(marker) = marker.upgrade() {
                record_panic(&marker);
            }
            host(info);
        })
    }

    pub(super) fn clear(self) -> Result<(), CrashMarkerError> {
        // Remove the file handle from shared state before clearing. A wrapper
        // racing with withdrawal cannot write after this operation finishes,
        // even if the underlying clear fails.
        if let Some(marker) = self.take_marker() {
            clear_file(&marker)?;
        }
        Ok(())
    }

    fn take_marker(&self) -> Option<File> {
        self.marker
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // Disarm a wrapper even if it already upgraded a weak reference.
        // Leave the state on disk for recovery.
        drop(self.take_marker());
    }
}

pub(super) fn discard_previous(directory: &Path) -> Result<(), CrashMarkerError> {
    if let Some(marker) = open_locked(directory, NAME, false)? {
        clear_file(&marker)?;
    }
    Ok(())
}

fn record_panic(marker: &Mutex<Option<File>>) {
    let Ok(locked) = marker.try_lock() else {
        return;
    };
    let Some(file) = locked.as_ref() else {
        return;
    };
    if file.write_all_at(&PANICKED[4..], 4).is_ok() {
        let _ = file.sync_data();
    }
}

fn read_previous(file: &File) -> io::Result<PreviousExit> {
    match file.metadata()?.len() {
        0 => return Ok(PreviousExit::NoMarker),
        len if len != RUNNING.len() as u64 => return Ok(PreviousExit::Indeterminate),
        _ => {}
    }
    let mut bytes = [0; RUNNING.len()];
    file.read_exact_at(&mut bytes, 0)?;
    Ok(match bytes {
        RUNNING => PreviousExit::AbnormalTermination,
        PANICKED => PreviousExit::RustPanicObserved,
        _ => PreviousExit::Indeterminate,
    })
}

fn clear_file(file: &File) -> io::Result<()> {
    // Keep the empty, locked inode. Unlinking while holding an inode lock
    // would let another process create and lock a different file at this path.
    file.set_len(0)?;
    file.sync_all()
}

pub(super) fn open_locked(
    directory: &Path,
    name: &str,
    create: bool,
) -> Result<Option<File>, CrashMarkerError> {
    let dir = match fs::symlink_metadata(directory) {
        Ok(info) => info,
        Err(error) if !create && error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !dir.is_dir() || dir.mode() & 0o077 != 0 {
        return Err(CrashMarkerError::PrivateDirectoryRequired);
    }

    let path = directory.join(name);
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    let created = if create {
        match options.create_new(true).mode(0o600).open(&path) {
            Ok(marker) => Some(marker),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => None,
            Err(error) => return Err(error.into()),
        }
    } else {
        None
    };
    let marker = if let Some(marker) = created {
        marker
    } else {
        let existing = match fs::symlink_metadata(&path) {
            Ok(info) => info,
            Err(error) if !create && error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if !is_private_marker(&existing, &dir) {
            return Err(CrashMarkerError::InsecureMarker);
        }
        options.create_new(false).open(&path)?
    };
    let opened = marker.metadata()?;
    let named = fs::symlink_metadata(path)?;
    if !is_private_marker(&opened, &dir)
        || !is_private_marker(&named, &dir)
        || (opened.dev(), opened.ino()) != (named.dev(), named.ino())
    {
        return Err(CrashMarkerError::InsecureMarker);
    }
    match marker.try_lock() {
        Ok(()) => Ok(Some(marker)),
        Err(TryLockError::WouldBlock) => Err(CrashMarkerError::InUse),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

fn is_private_marker(file: &Metadata, directory: &Metadata) -> bool {
    file.is_file() && file.mode() & 0o077 == 0 && file.nlink() == 1 && file.uid() == directory.uid()
}

#[cfg(test)]
mod tests;
