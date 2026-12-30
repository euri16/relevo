//! One local job at a time without a memory turn.
//!
//! A local job takes a memory turn before it runs. When nobody can say whether there is
//! room (the coordinator, the worker or the memory queue does not answer), every waiting
//! job would start at once, and together they can take the whole machine. With
//! `require_local_turn` they go one by one instead: each holds a lock on
//! `<state dir>/no-turn.lock` while it runs. The kernel drops the lock when relevo ends,
//! however it ends.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;

use anyhow::{Context, Result};

const LOCK_NAME: &str = "no-turn.lock";

/// Held while a job runs without a memory turn.
#[derive(Debug)]
pub struct Solo {
    _lock: File,
}

/// Take the lock in relevo's state directory, or `None` while another job holds it.
pub fn try_take() -> Result<Option<Solo>> {
    let dir = crate::runs::state_dir()?;
    std::fs::create_dir_all(&dir).with_context(|| format!("cannot create {}", dir.display()))?;
    try_take_in(&dir)
}

fn try_take_in(dir: &Path) -> Result<Option<Solo>> {
    let path = dir.join(LOCK_NAME);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .with_context(|| format!("cannot open {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(Solo { _lock: file })),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(err)) => {
            Err(err).with_context(|| format!("cannot lock {}", path.display()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_holder_at_a_time() {
        let tmp = tempfile::tempdir().unwrap();
        let first = try_take_in(tmp.path()).unwrap();
        assert!(first.is_some());
        assert!(try_take_in(tmp.path()).unwrap().is_none());
        drop(first);
        assert!(try_take_in(tmp.path()).unwrap().is_some());
    }

    #[test]
    fn a_lock_that_cannot_be_kept_is_an_error() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(try_take_in(&tmp.path().join("missing")).is_err());
    }
}
