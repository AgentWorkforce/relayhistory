//! Exclusive file locks used by sync and hydration.
use std::fs::File;
use std::io;

pub fn try_lock_exclusive(file: &File) -> io::Result<()> {
    imp::try_lock_exclusive(file)
}

pub fn unlock(file: &File) -> io::Result<()> {
    imp::unlock(file)
}

// Keep rustix's `flock` on Unix: Rust 1.89's stdlib `File::try_lock` still
// returns `Unsupported` on OpenBSD and Android, and `rustix` is already a
// Unix dependency for `statfs`/`statvfs` and `kill(pid, 0)`.
#[cfg(unix)]
mod imp {
    use super::*;
    use rustix::fs::FlockOperation;

    pub fn try_lock_exclusive(file: &File) -> io::Result<()> {
        match rustix::fs::flock(file, FlockOperation::NonBlockingLockExclusive) {
            Err(err) if err == rustix::io::Errno::AGAIN || err == rustix::io::Errno::WOULDBLOCK => {
                Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    io::Error::from(err),
                ))
            }
            other => other.map_err(io::Error::from),
        }
    }

    pub fn unlock(file: &File) -> io::Result<()> {
        rustix::fs::flock(file, FlockOperation::Unlock).map_err(io::Error::from)
    }
}

#[cfg(not(unix))]
mod imp {
    use super::*;
    use std::fs::TryLockError;

    pub fn try_lock_exclusive(file: &File) -> io::Result<()> {
        match file.try_lock() {
            Ok(()) => Ok(()),
            Err(TryLockError::WouldBlock) => Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "file is locked by another process",
            )),
            Err(TryLockError::Error(err)) => Err(err),
        }
    }

    pub fn unlock(file: &File) -> io::Result<()> {
        file.unlock()
    }
}
