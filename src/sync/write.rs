//! Writing one extracted file. On Unix every directory on the way is opened relative to
//! the one before with `O_NOFOLLOW`, starting from the workspace or from the allowed root
//! a followed link resolves into, and what a link resolved to is checked again on the open
//! descriptor. The temporary file is created and renamed relative to the open directory it
//! lands in, so a path swapped for a symlink after the checks fails the write instead of
//! redirecting it.

use std::io::{Read, Write};
use std::path::Path;

use anyhow::{Context, Result};

use super::{LinkPolicy, PART_PREFIX};

/// How many random temporary names a write tries before it gives up.
const ATTEMPTS: usize = 16;

fn part_name() -> String {
    format!("{PART_PREFIX}{}", uuid::Uuid::new_v4().simple())
}

/// Write exactly `len` bytes from `src` to `rel` below `dest` with `mode`, through the
/// symlinks `links` allows for writing, replacing what is there in one rename. A symlinked
/// directory it does not allow stops the write; a symlinked file it does not allow is
/// replaced by the file. On any failure the temporary file is removed and the target is
/// left as it was.
pub(super) fn write_entry(
    dest: &Path,
    rel: &Path,
    links: Option<&LinkPolicy>,
    src: &mut impl Read,
    len: u64,
    mode: u32,
) -> Result<()> {
    imp::write_entry(dest, rel, links, src, len, mode)
}

/// Copy exactly `len` bytes from `src` into `file` and set its mode on the descriptor.
fn fill(
    file: &mut std::fs::File,
    src: &mut impl Read,
    len: u64,
    mode: u32,
    shown: &Path,
) -> Result<()> {
    let copied = std::io::copy(&mut Read::take(&mut *src, len), file)
        .with_context(|| format!("failed to write {}", shown.display()))?;
    if copied != len {
        anyhow::bail!("{} ended after {copied} of {len} bytes", shown.display());
    }
    file.flush()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(mode & 0o777))?;
    }
    #[cfg(not(unix))]
    let _ = mode;
    Ok(())
}

#[cfg(unix)]
mod imp {
    use std::ffi::{OsStr, OsString};
    use std::fs::File;
    use std::io::Read;
    use std::os::fd::OwnedFd;
    use std::path::{Component, Path};

    use anyhow::{Context, Result, bail};
    use rustix::fs::{AtFlags, CWD, FileType, Mode, OFlags, RawMode, Stat};
    use rustix::io::Errno;

    use super::{ATTEMPTS, LinkPolicy, fill, part_name};

    fn dir_flags() -> OFlags {
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
    }

    #[allow(clippy::unnecessary_cast)]
    fn kind_and_owner(st: &Stat) -> (FileType, u32) {
        (
            FileType::from_raw_mode(st.st_mode as RawMode),
            st.st_uid as u32,
        )
    }

    /// What `name` in `dir` is, without following a link.
    fn kind_at(dir: &OwnedFd, name: &OsStr) -> Option<(FileType, u32)> {
        rustix::fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)
            .ok()
            .map(|st| kind_and_owner(&st))
    }

    /// Open a trusted directory by path: the workspace, or an allowed root.
    fn open_trusted(path: &Path) -> Result<OwnedFd> {
        rustix::fs::openat(
            CWD,
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .with_context(|| format!("failed to open {}", path.display()))
    }

    /// Open the directory `name` in `dir`, never through a symlink, creating it first
    /// when `create` and it is missing.
    fn open_child(dir: &OwnedFd, name: &OsStr, create: bool, shown: &Path) -> Result<OwnedFd> {
        match rustix::fs::openat(dir, name, dir_flags(), Mode::empty()) {
            Err(Errno::NOENT) if create => {
                match rustix::fs::mkdirat(dir, name, Mode::RWXU | Mode::RWXG | Mode::RWXO) {
                    Ok(()) | Err(Errno::EXIST) => {}
                    Err(e) => {
                        return Err(e)
                            .with_context(|| format!("failed to create {}", shown.display()));
                    }
                }
                rustix::fs::openat(dir, name, dir_flags(), Mode::empty())
                    .with_context(|| format!("failed to open {}", shown.display()))
            }
            other => other.with_context(|| format!("failed to open {}", shown.display())),
        }
    }

    /// Open the directory `below` an allowed `root`, one component at a time.
    pub(super) fn open_below(root: &Path, below: &Path) -> Result<OwnedFd> {
        let mut dir = open_trusted(root)?;
        let mut shown = root.to_path_buf();
        for comp in below.components() {
            let Component::Normal(name) = comp else {
                bail!("unexpected path component in {}", below.display());
            };
            shown.push(name);
            dir = open_child(&dir, name, false, &shown)?;
        }
        Ok(dir)
    }

    /// The directory the allowed symlink `link` points to, opened from its allowed root and
    /// checked on the descriptor: still a directory the user owns.
    fn open_linked_dir(policy: &LinkPolicy, link: &Path) -> Result<OwnedFd> {
        let changed = || {
            format!(
                "refusing to extract through symlink {}: its target changed",
                link.display()
            )
        };
        let (root, below) = policy.resolve(link).with_context(changed)?;
        let dir = open_below(&root, &below).with_context(changed)?;
        let (kind, owner) = kind_and_owner(&rustix::fs::fstat(&dir)?);
        if kind != FileType::Directory || owner != policy.uid() {
            bail!(changed());
        }
        Ok(dir)
    }

    /// The directory and name of the file the allowed symlink `link` points to, the
    /// directory opened from its allowed root and the name checked in it: still a regular
    /// file the user owns. `None` when the link does not point to a file below a root.
    fn open_linked_file(policy: &LinkPolicy, link: &Path) -> Result<Option<(OwnedFd, OsString)>> {
        let changed = || {
            format!(
                "refusing to write through symlink {}: its target changed",
                link.display()
            )
        };
        let Some((root, below)) = policy.resolve(link) else {
            return Ok(None);
        };
        let (Some(name), Some(parent)) = (below.file_name(), below.parent()) else {
            return Ok(None);
        };
        let dir = open_below(&root, parent).with_context(changed)?;
        match kind_at(&dir, name) {
            Some((FileType::RegularFile, owner)) if owner == policy.uid() => {
                Ok(Some((dir, name.to_os_string())))
            }
            _ => bail!(changed()),
        }
    }

    /// The open directory `rel` is written in, and the name it is written as.
    fn open_target(
        dest: &Path,
        rel: &Path,
        links: Option<&LinkPolicy>,
    ) -> Result<(OwnedFd, OsString)> {
        let name = rel
            .file_name()
            .with_context(|| format!("no file name in {}", rel.display()))?;
        let mut dir = open_trusted(dest)?;
        let mut shown = dest.to_path_buf();
        for comp in rel.parent().into_iter().flat_map(Path::components) {
            let part = match comp {
                Component::Normal(part) => part,
                Component::CurDir => continue,
                _ => bail!("unexpected path component in {}", rel.display()),
            };
            shown.push(part);
            dir = match kind_at(&dir, part) {
                Some((FileType::Symlink, _)) => match links {
                    Some(policy) if policy.allows_write(&shown) => open_linked_dir(policy, &shown)?,
                    Some(policy) if policy.allows(&shown) => bail!(
                        "refusing to extract through symlink {}: you cannot write where it points",
                        shown.display()
                    ),
                    _ => bail!("refusing to extract through symlink {}", shown.display()),
                },
                _ => open_child(&dir, part, true, &shown)?,
            };
        }
        shown.push(name);
        if let Some((FileType::Symlink, _)) = kind_at(&dir, name)
            && let Some(policy) = links.filter(|p| p.allows_write(&shown))
            && let Some(found) = open_linked_file(policy, &shown)?
        {
            return Ok(found);
        }
        Ok((dir, name.to_os_string()))
    }

    /// A new temporary file in `dir` with a random name, created only if the name is free.
    fn create_part(dir: &OwnedFd, shown: &Path) -> Result<(File, String)> {
        for _ in 0..ATTEMPTS {
            let tmp = part_name();
            match rustix::fs::openat(
                dir,
                tmp.as_str(),
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            ) {
                Ok(fd) => return Ok((File::from(fd), tmp)),
                Err(Errno::EXIST) => continue,
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!("failed to create a temporary file for {}", shown.display())
                    });
                }
            }
        }
        bail!(
            "no free temporary file name for {} after {ATTEMPTS} tries",
            shown.display()
        )
    }

    pub(super) fn write_entry(
        dest: &Path,
        rel: &Path,
        links: Option<&LinkPolicy>,
        src: &mut impl Read,
        len: u64,
        mode: u32,
    ) -> Result<()> {
        let shown = dest.join(rel);
        let (dir, name) = open_target(dest, rel, links)?;
        let (mut file, tmp) = create_part(&dir, &shown)?;
        let written = fill(&mut file, src, len, mode, &shown).and_then(|()| {
            rustix::fs::renameat(&dir, tmp.as_str(), &dir, name.as_os_str())
                .with_context(|| format!("failed to move {} into place", shown.display()))
        });
        if written.is_err() {
            let _ = rustix::fs::unlinkat(&dir, tmp.as_str(), AtFlags::empty());
        }
        written
    }
}

#[cfg(not(unix))]
mod imp {
    use std::fs;
    use std::io::Read;
    use std::path::Path;

    use anyhow::{Context, Result, bail};

    use super::{ATTEMPTS, LinkPolicy, fill, part_name};

    pub(super) fn write_entry(
        dest: &Path,
        rel: &Path,
        links: Option<&LinkPolicy>,
        src: &mut impl Read,
        len: u64,
        mode: u32,
    ) -> Result<()> {
        let mut cur = dest.to_path_buf();
        for comp in rel.parent().into_iter().flat_map(Path::components) {
            cur.push(comp);
            if fs::symlink_metadata(&cur).is_ok_and(|m| m.file_type().is_symlink())
                && !links.is_some_and(|p| p.allows_write(&cur))
            {
                bail!("refusing to extract through symlink {}", cur.display());
            }
        }
        fs::create_dir_all(&cur)?;
        let mut path = dest.join(rel);
        if fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_symlink())
            && links.is_some_and(|p| p.allows_write(&path))
            && let Ok(target) = fs::canonicalize(&path)
            && fs::metadata(&target).is_ok_and(|m| m.is_file())
        {
            path = target;
        }
        let dir = path
            .parent()
            .with_context(|| format!("no parent directory for {}", path.display()))?;
        for _ in 0..ATTEMPTS {
            let tmp = dir.join(part_name());
            let mut file = match fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
            {
                Ok(file) => file,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => {
                    return Err(e).with_context(|| format!("failed to create {}", tmp.display()));
                }
            };
            let written = fill(&mut file, src, len, mode, &path).and_then(|()| {
                fs::rename(&tmp, &path)
                    .with_context(|| format!("failed to move {} into place", path.display()))
            });
            if written.is_err() {
                let _ = fs::remove_file(&tmp);
            }
            return written;
        }
        bail!(
            "no free temporary file name for {} after {ATTEMPTS} tries",
            path.display()
        )
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::path::Path;

    /// Below an allowed root, every component is opened without following a link, so a
    /// directory swapped for a link after the target was resolved stops the write.
    #[test]
    fn components_below_a_root_are_never_followed() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        fs::create_dir_all(root.join("real/sub")).unwrap();
        symlink(root.join("real"), root.join("swapped")).unwrap();
        assert!(super::imp::open_below(&root, Path::new("real/sub")).is_ok());
        let err = super::imp::open_below(&root, Path::new("swapped/sub")).unwrap_err();
        assert!(format!("{err:#}").contains("swapped"), "{err:#}");
    }
}
