//! One download at a time per output file, across processes.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

/// Another download holds the lock of the same output file.
#[derive(Debug, thiserror::Error)]
#[error("another download is writing to the same file ({} is locked)", .0.display())]
pub(crate) struct AlreadyRunning(PathBuf);

/// The lock of an output file, held until this value is dropped.
///
/// The system releases it when the process ends, however it ends: a lock file left by a killed
/// process blocks nothing. It is a file of its own because the `.part` file and the state are
/// both replaced or renamed during a download.
#[derive(Debug)]
pub(crate) struct OutputLock {
    /// `None` when the lock could not be taken for another reason than being held.
    file: Option<File>,
    #[cfg_attr(windows, allow(dead_code))]
    path: PathBuf,
}

impl OutputLock {
    /// Takes the lock file at `path`, or fails with [`AlreadyRunning`] at once if it is held.
    ///
    /// Any other error leaves the download unprotected rather than failing it: some network
    /// shares have no locks, and a file already complete can be in a read-only directory.
    pub async fn acquire(path: PathBuf) -> anyhow::Result<Self> {
        // A network share may take its time.
        tokio::task::spawn_blocking(move || match lock_file(&path) {
            Ok(Some(file)) => Ok(Self {
                file: Some(file),
                path,
            }),
            Ok(None) => Err(AlreadyRunning(path).into()),
            Err(e) => {
                tracing::debug!(path = %path.display(), "downloading without a lock: {e}");
                Ok(Self { file: None, path })
            }
        })
        .await?
    }
}

/// Opens and locks the file at `path`; `None` if another handle has locked it.
#[cfg(unix)]
fn lock_file(path: &Path) -> io::Result<Option<File>> {
    use std::os::unix::fs::MetadataExt;
    loop {
        let file = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        if let Err(e) = flock(&file, libc::LOCK_EX | libc::LOCK_NB) {
            return match e.kind() {
                io::ErrorKind::WouldBlock => Ok(None),
                io::ErrorKind::Interrupted => continue,
                _ => Err(e),
            };
        }
        // The previous holder may have deleted the file between the two calls: the lock is then
        // on a file nobody else can open, and protects nothing.
        let locked = file.metadata()?;
        match std::fs::metadata(path) {
            Ok(current) if (current.dev(), current.ino()) == (locked.dev(), locked.ino()) => {
                return Ok(Some(file));
            }
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
}

#[cfg(unix)]
fn flock(file: &File, operation: libc::c_int) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: `flock` only takes the descriptor, which `file` keeps open during the call.
    match unsafe { libc::flock(file.as_raw_fd(), operation) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

#[cfg(unix)]
impl Drop for OutputLock {
    fn drop(&mut self) {
        if let Some(file) = &self.file {
            // Deleted while still locked, so that this is never another download's file.
            let _ = std::fs::remove_file(&self.path);
            // Closing is not enough if the process has forked: the child holds the lock too.
            let _ = flock(file, libc::LOCK_UN);
        }
    }
}

/// Opens the file at `path` without sharing it, which is a lock on Windows; `None` if it is
/// already open. The system deletes the file when the handle closes, even if the process is
/// killed.
#[cfg(windows)]
fn lock_file(path: &Path) -> io::Result<Option<File>> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_FLAG_DELETE_ON_CLOSE: u32 = 0x0400_0000;
    const ERROR_SHARING_VIOLATION: i32 = 32;
    let opened = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .share_mode(0)
        .custom_flags(FILE_FLAG_DELETE_ON_CLOSE)
        .open(path);
    match opened {
        Ok(file) => Ok(Some(file)),
        Err(e) if e.raw_os_error() == Some(ERROR_SHARING_VIOLATION) => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(not(any(unix, windows)))]
fn lock_file(_: &Path) -> io::Result<Option<File>> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn one_holder_at_a_time_and_nothing_left() {
        let path = std::env::temp_dir().join(format!("riprendi_lock_{}", std::process::id()));
        // Left by a killed process: it is not locked, so it does not count.
        std::fs::write(&path, "").unwrap();
        for _ in 0..2 {
            let held = OutputLock::acquire(path.clone()).await.unwrap();
            assert!(held.file.is_some());
            let refused = OutputLock::acquire(path.clone()).await.unwrap_err();
            assert!(refused.is::<AlreadyRunning>(), "{refused:#}");
            drop(held);
            assert!(!path.exists());
        }
    }

    /// Holders that come and go delete the file under each other.
    #[test]
    fn never_two_holders_under_contention() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let path = std::env::temp_dir().join(format!("riprendi_race_{}", std::process::id()));
        let (holders, taken) = (AtomicUsize::new(0), AtomicUsize::new(0));
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..2000 {
                        // On Windows, opening can also fail while the file is being deleted.
                        let Ok(Some(file)) = lock_file(&path) else {
                            continue;
                        };
                        let lock = OutputLock {
                            file: Some(file),
                            path: path.clone(),
                        };
                        assert_eq!(holders.fetch_add(1, Ordering::SeqCst), 0);
                        taken.fetch_add(1, Ordering::SeqCst);
                        holders.fetch_sub(1, Ordering::SeqCst);
                        drop(lock);
                    }
                });
            }
        });
        assert!(taken.into_inner() > 0);
    }

    #[tokio::test]
    async fn a_directory_that_cannot_be_written_is_not_an_error() {
        let path = std::env::temp_dir().join("riprendi_no_such_dir/f.lock");
        assert!(OutputLock::acquire(path).await.unwrap().file.is_none());
    }
}
