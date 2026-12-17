use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result};
use globset::{Glob, GlobSet, GlobSetBuilder};
use ignore::WalkBuilder;
use serde::{Deserialize, Serialize};

use crate::protocol::{FetchManifestResponse, ManifestEntry, ManifestResponse};
use crate::security::validate_relative_path;

mod git;
mod write;

pub use git::{GitSource, GitWorkspace, is_git_path};

/// The symlinks a client may follow when it syncs a workspace: links it owns that, once
/// resolved, point inside one of the allowed roots at something it also owns. Workers
/// never follow links; only the client builds a policy, from `follow_links`.
#[derive(Debug, Clone, Default)]
pub struct LinkPolicy {
    roots: Vec<PathBuf>,
    uid: u32,
}

impl LinkPolicy {
    /// A policy for `roots`; a root that does not resolve is left out.
    pub fn new(roots: &[PathBuf]) -> Self {
        Self {
            roots: roots
                .iter()
                .filter_map(|r| fs::canonicalize(r).ok())
                .collect(),
            uid: crate::security::current_uid(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.roots.is_empty()
    }

    /// Whether the symlink at `link` may be followed.
    pub fn allows(&self, link: &Path) -> bool {
        let Ok(link_meta) = fs::symlink_metadata(link) else {
            return false;
        };
        if !link_meta.file_type().is_symlink() || !owned_by(&link_meta, self.uid) {
            return false;
        }
        let Ok(target) = fs::canonicalize(link) else {
            return false;
        };
        self.roots.iter().any(|r| target.starts_with(r))
            && fs::metadata(&target).is_ok_and(|m| owned_by(&m, self.uid))
    }

    /// Whether a fetch may write through the symlink at `link`: it [`allows`](Self::allows)
    /// it, and the user may write in the directory the write lands in (the linked
    /// directory itself, or the linked file's directory, where the file is replaced).
    pub fn allows_write(&self, link: &Path) -> bool {
        if !self.allows(link) {
            return false;
        }
        let Ok(target) = fs::canonicalize(link) else {
            return false;
        };
        let dir = if target.is_dir() {
            target.as_path()
        } else {
            match target.parent() {
                Some(parent) => parent,
                None => return false,
            }
        };
        writable_dir(dir)
    }

    /// The allowed root `link` resolves into, and the rest of its target below that root,
    /// checked again at the time of the write.
    fn resolve(&self, link: &Path) -> Option<(PathBuf, PathBuf)> {
        let target = fs::canonicalize(link).ok()?;
        let root = self.roots.iter().find(|r| target.starts_with(r))?;
        let below = target.strip_prefix(root).ok()?.to_path_buf();
        Some((root.clone(), below))
    }

    fn uid(&self) -> u32 {
        self.uid
    }
}

/// Whether the user may create and rename files in `dir`.
#[cfg(unix)]
fn writable_dir(dir: &Path) -> bool {
    use rustix::fs::Access;
    rustix::fs::access(dir, Access::WRITE_OK | Access::EXEC_OK).is_ok()
}

#[cfg(not(unix))]
fn writable_dir(dir: &Path) -> bool {
    fs::metadata(dir).is_ok_and(|m| !m.permissions().readonly())
}

/// Whether `rel` under `root` crosses only symlinks `links` allows; with no policy, any
/// symlink below `root` (a parent directory or the entry itself) makes it refused.
pub fn crosses_only_allowed_links(links: Option<&LinkPolicy>, root: &Path, rel: &Path) -> bool {
    let mut cur = root.to_path_buf();
    for comp in rel.components() {
        cur.push(comp);
        if fs::symlink_metadata(&cur).is_ok_and(|m| m.file_type().is_symlink())
            && !links.is_some_and(|p| p.allows(&cur))
        {
            return false;
        }
    }
    true
}

#[cfg(unix)]
fn owned_by(meta: &fs::Metadata, uid: u32) -> bool {
    use std::os::unix::fs::MetadataExt;
    meta.uid() == uid
}

#[cfg(not(unix))]
fn owned_by(_meta: &fs::Metadata, _uid: u32) -> bool {
    true
}

/// A walker over `root` that follows exactly the symlinks `links` allows (none without
/// a policy), and with `skip_git` leaves out the `.git` at the top of `root`.
fn walker_for(root: &Path, links: Option<&LinkPolicy>, skip_git: bool) -> WalkBuilder {
    let mut walker = WalkBuilder::new(root);
    let links = links.filter(|p| !p.is_empty()).cloned();
    walker.follow_links(links.is_some());
    if links.is_some() || skip_git {
        walker.filter_entry(move |e| {
            if skip_git && e.depth() == 1 && e.file_name() == git::DOT_GIT {
                return false;
            }
            links
                .as_ref()
                .is_none_or(|policy| !e.path_is_symlink() || policy.allows(e.path()))
        });
    }
    walker
}

/// Build a compiled GlobSet from pattern strings.
pub fn build_globset(patterns: &[String]) -> Result<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for p in patterns {
        let g = Glob::new(p).with_context(|| format!("invalid glob pattern '{p}'"))?;
        builder.add(g);
    }
    builder.build().context("failed to compile globset")
}

/// Convert a relative path into a normalized forward-slash string.
fn to_posix_rel(path: &Path) -> String {
    path.components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

/// Stream-hash a file with BLAKE3.
pub fn hash_file_blake3(path: &Path) -> Result<String> {
    let mut f = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().to_hex().to_string())
}

fn file_mode_and_mtime(meta: &fs::Metadata) -> (u32, i64) {
    #[cfg(unix)]
    let mode = {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o777
    };
    #[cfg(not(unix))]
    let mode = 0o644;

    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);

    (mode, mtime)
}

/// Scan `root` for syncable files, applying `excludes` and optional `.gitignore` filtering.
/// Temporary files of writes are never listed, and stale ones are removed on the way.
/// The `.git` at the top of `root` is never read as it is: the files listed under `.git/`
/// are those of the self-contained repository [`GitWorkspace`] builds from it (none when
/// it has no usable one), filtered by `excludes` too.
/// Returns `(entries, total_bytes)`.
pub fn build_manifest(
    root: &Path,
    excludes: &[String],
    respect_gitignore: bool,
) -> Result<(Vec<ManifestEntry>, u64)> {
    build_manifest_with(root, excludes, respect_gitignore, None)
}

/// [`build_manifest`] that also lists what lies behind the symlinks `links` allows, at
/// the link's path, as if the files were there.
pub fn build_manifest_with(
    root: &Path,
    excludes: &[String],
    respect_gitignore: bool,
    links: Option<&LinkPolicy>,
) -> Result<(Vec<ManifestEntry>, u64)> {
    let exclude_set = build_globset(excludes)?;

    let mut walker = walker_for(root, links, true);
    walker
        .hidden(false)
        .git_ignore(respect_gitignore)
        .git_exclude(false)
        .git_global(false)
        .parents(false)
        .add_custom_ignore_filename(".relevoignore");

    let mut entries = Vec::new();
    let mut total_bytes: u64 = 0;

    for dent in walker.build() {
        let dent = match dent {
            Ok(d) => d,
            Err(_) => continue,
        };
        let path = dent.path();
        if path == root {
            continue;
        }
        let rel = match path.strip_prefix(root) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let rel_str = to_posix_rel(rel);
        if exclude_set.is_match(&rel_str) || skip_part_file(path) {
            continue;
        }
        let Some(meta) = synced_file_meta(path, dent.path_is_symlink(), links) else {
            continue;
        };
        let (mode, mtime) = file_mode_and_mtime(&meta);
        let size = meta.len();
        let blake3 = hash_file_blake3(path)?;
        total_bytes = total_bytes.saturating_add(size);
        entries.push(ManifestEntry {
            path: rel_str,
            size,
            mtime,
            mode,
            blake3,
        });
    }

    if let Some(git) = GitWorkspace::resolve(root) {
        for (rel, source) in git.iter() {
            if exclude_set.is_match(rel) {
                continue;
            }
            // An object a concurrent `git gc` removed is left out, not a failed scan.
            let Some(entry) = git_manifest_entry(rel, source) else {
                continue;
            };
            total_bytes = total_bytes.saturating_add(entry.size);
            entries.push(entry);
        }
    }

    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok((entries, total_bytes))
}

/// The manifest entry of one file of the carried `.git`.
fn git_manifest_entry(rel: &str, source: &GitSource) -> Option<ManifestEntry> {
    let (size, mtime, mode, blake3) = match source {
        GitSource::File(path) => {
            let meta = fs::symlink_metadata(path).ok()?;
            if !meta.file_type().is_file() {
                return None;
            }
            let (mode, mtime) = file_mode_and_mtime(&meta);
            (meta.len(), mtime, mode, hash_file_blake3(path).ok()?)
        }
        GitSource::Bytes(bytes) => (
            bytes.len() as u64,
            0,
            0o644,
            blake3::hash(bytes).to_hex().to_string(),
        ),
    };
    Some(ManifestEntry {
        path: rel.to_string(),
        size,
        mtime,
        mode,
        blake3,
    })
}

/// Metadata of a walked entry that syncs as a regular file: a regular file, or a symlink
/// `links` allows to one (the walker already refused the others).
fn synced_file_meta(
    path: &Path,
    is_link: bool,
    links: Option<&LinkPolicy>,
) -> Option<fs::Metadata> {
    let meta = if is_link && links.is_some() {
        fs::metadata(path).ok()?
    } else {
        fs::symlink_metadata(path).ok()?
    };
    meta.file_type().is_file().then_some(meta)
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct WorkspaceMetaCache {
    last_used: i64,
    files: HashMap<String, ManifestEntry>,
}

fn meta_cache_path(workspace_dir: &Path) -> PathBuf {
    let mut p = workspace_dir.as_os_str().to_os_string();
    p.push(".meta.json");
    PathBuf::from(p)
}

fn load_meta_cache(workspace_dir: &Path) -> WorkspaceMetaCache {
    let path = meta_cache_path(workspace_dir);
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

pub fn touch_workspace_meta(workspace_dir: &Path, now: i64) {
    let mut cache = load_meta_cache(workspace_dir);
    cache.last_used = now;
    let path = meta_cache_path(workspace_dir);
    if let Ok(json) = serde_json::to_string(&cache) {
        let _ = fs::write(path, json);
    }
}

pub fn workspace_last_used(workspace_dir: &Path) -> i64 {
    let cache = load_meta_cache(workspace_dir);
    if cache.last_used > 0 {
        return cache.last_used;
    }
    fs::metadata(workspace_dir)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Compare a client manifest against a worker workspace:
/// - deletes non-excluded files present on the worker that are absent from `client_files`;
/// - returns the list of paths the worker is missing or has stale.
pub fn diff_workspace_manifest(
    workspace_dir: &Path,
    client_files: &[ManifestEntry],
    excludes: &[String],
    now: i64,
) -> Result<ManifestResponse> {
    fs::create_dir_all(workspace_dir)
        .with_context(|| format!("failed to create workspace {}", workspace_dir.display()))?;

    let exclude_set = build_globset(excludes)?;
    let mut cache = load_meta_cache(workspace_dir);

    let mut client_set = HashSet::with_capacity(client_files.len());
    for entry in client_files {
        validate_relative_path(&entry.path)?;
        client_set.insert(entry.path.as_str());
    }

    // Walk existing workspace files and delete stale non-excluded files. Temporary files of
    // writes are left to `skip_part_file`, which removes only the ones left over.
    // Skip what the client's manifest never sends (gitignored or `.relevoignore`d
    // paths), so outputs a build generates outside `build/` (for example
    // `src/*/generated/`) survive between jobs and keep remote builds incremental.
    let mut deleted = 0usize;
    let mut walker = WalkBuilder::new(workspace_dir);
    walker
        .hidden(false)
        .follow_links(false)
        .git_ignore(true)
        .git_exclude(false)
        .git_global(false)
        .parents(false)
        .add_custom_ignore_filename(".relevoignore");

    let mut dirs_to_check = Vec::new();
    for dent in walker.build() {
        let dent = match dent {
            Ok(d) => d,
            Err(_) => continue,
        };
        let path = dent.path();
        if path == workspace_dir {
            continue;
        }
        let rel = match path.strip_prefix(workspace_dir) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let rel_str = to_posix_rel(rel);
        if exclude_set.is_match(&rel_str) || skip_part_file(path) {
            continue;
        }
        let meta = match fs::symlink_metadata(path) {
            Ok(m) => m,
            Err(_) => continue,
        };
        if meta.file_type().is_dir() {
            dirs_to_check.push(path.to_path_buf());
            continue;
        }
        if !client_set.contains(rel_str.as_str()) {
            let _ = fs::remove_file(path);
            cache.files.remove(&rel_str);
            deleted += 1;
        }
    }

    // Prune empty non-excluded directories (deepest first).
    dirs_to_check.sort_by_key(|d| std::cmp::Reverse(d.components().count()));
    for d in dirs_to_check {
        let _ = fs::remove_dir(&d);
    }

    // Determine which files are missing or stale on the worker.
    let mut needed = Vec::new();
    let mut updated_cache = HashMap::with_capacity(client_files.len());

    for entry in client_files {
        let rel = validate_relative_path(&entry.path)?;
        let full = workspace_dir.join(&rel);
        let Ok(meta) = fs::symlink_metadata(&full) else {
            needed.push(entry.path.clone());
            continue;
        };
        if !meta.file_type().is_file() {
            let _ = fs::remove_file(&full);
            needed.push(entry.path.clone());
            continue;
        }

        let (disk_mode, disk_mtime) = file_mode_and_mtime(&meta);
        let disk_size = meta.len();

        let disk_hash = if let Some(cached) = cache.files.get(&entry.path)
            && cached.size == disk_size
            && cached.mtime == disk_mtime
            && cached.mode == disk_mode
        {
            cached.blake3.clone()
        } else {
            match hash_file_blake3(&full) {
                Ok(h) => h,
                Err(_) => {
                    needed.push(entry.path.clone());
                    continue;
                }
            }
        };

        if disk_hash != entry.blake3 || disk_mode != (entry.mode & 0o777) {
            needed.push(entry.path.clone());
        } else {
            updated_cache.insert(
                entry.path.clone(),
                ManifestEntry {
                    path: entry.path.clone(),
                    size: disk_size,
                    mtime: disk_mtime,
                    mode: disk_mode,
                    blake3: disk_hash,
                },
            );
        }
    }

    cache.last_used = now;
    cache.files = updated_cache;
    if let Ok(json) = serde_json::to_string(&cache) {
        let _ = fs::write(meta_cache_path(workspace_dir), json);
    }

    Ok(ManifestResponse { needed, deleted })
}

/// Pack a selected list of relative paths under `root` into a zstd-compressed tar stream
/// written to any `Write` sink (enabling constant-memory streaming downloads). A path that
/// crosses a symlink below `root` is left out.
pub fn pack_zstd_tar_writer<W: Write>(root: &Path, paths: &[String], writer: W) -> Result<()> {
    pack_paths(root, paths, writer, None, None)
}

/// The client's upload: [`pack_zstd_tar_writer`] that reads through the symlinks `links`
/// allows and takes every path under `.git/` from the workspace's [`GitWorkspace`], never
/// from the files there, so the original config, hooks or anything else the manifest did
/// not list cannot leave even when a worker asks for it.
pub fn pack_zstd_tar_writer_with<W: Write>(
    root: &Path,
    paths: &[String],
    writer: W,
    links: Option<&LinkPolicy>,
) -> Result<()> {
    let git = GitWorkspace::resolve(root).unwrap_or_default();
    pack_paths(root, paths, writer, links, Some(&git))
}

fn pack_paths<W: Write>(
    root: &Path,
    paths: &[String],
    writer: W,
    links: Option<&LinkPolicy>,
    git: Option<&GitWorkspace>,
) -> Result<()> {
    let mut encoder =
        zstd::stream::Encoder::new(writer, 3).context("failed to initialize zstd encoder")?;
    {
        let mut tar_builder = tar::Builder::new(&mut encoder);
        tar_builder.follow_symlinks(false);
        for rel_str in paths {
            let rel = validate_relative_path(rel_str)?;
            // Checked on the normalized path, so `./.git/config` is caught too.
            let normalized = to_posix_rel(&rel);
            if let Some(git) = git
                && is_git_path(&normalized)
            {
                let source = git
                    .get(&normalized)
                    .with_context(|| format!("{rel_str} is not part of the workspace's git"))?;
                append_git_file(&mut tar_builder, &rel, source)?;
                continue;
            }
            if is_part_file(&rel) || !crosses_only_allowed_links(links, root, &rel) {
                continue;
            }
            let full = root.join(&rel);
            let meta = fs::metadata(&full)
                .with_context(|| format!("failed to stat {}", full.display()))?;
            if !meta.file_type().is_file() {
                continue;
            }
            let mut f =
                File::open(&full).with_context(|| format!("failed to open {}", full.display()))?;
            let (mode, mtime) = file_mode_and_mtime(&meta);
            append_regular(&mut tar_builder, &rel, &mut f, meta.len(), mode, mtime)?;
        }
        tar_builder
            .finish()
            .context("failed to finish tar stream")?;
    }
    encoder.finish().context("failed to finish zstd stream")?;
    Ok(())
}

fn append_regular<W: Write>(
    tar_builder: &mut tar::Builder<W>,
    rel: &Path,
    data: &mut impl Read,
    size: u64,
    mode: u32,
    mtime: i64,
) -> Result<()> {
    let mut header = tar::Header::new_gnu();
    header.set_size(size);
    header.set_mode(mode);
    header.set_mtime(mtime.max(0) as u64);
    header.set_entry_type(tar::EntryType::Regular);
    header.set_cksum();
    tar_builder
        .append_data(&mut header, rel, data)
        .with_context(|| format!("failed to append {} to tar", rel.display()))
}

/// Append one file of the carried `.git` at `rel`; a file of the repository is read
/// without following symlinks.
fn append_git_file<W: Write>(
    tar_builder: &mut tar::Builder<W>,
    rel: &Path,
    source: &GitSource,
) -> Result<()> {
    match source {
        GitSource::File(path) => {
            let meta = fs::symlink_metadata(path)
                .with_context(|| format!("failed to stat {}", path.display()))?;
            if !meta.file_type().is_file() {
                anyhow::bail!("{} is not a regular file", path.display());
            }
            let mut f =
                File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
            let (mode, mtime) = file_mode_and_mtime(&meta);
            append_regular(tar_builder, rel, &mut f, meta.len(), mode, mtime)
        }
        GitSource::Bytes(bytes) => append_regular(
            tar_builder,
            rel,
            &mut bytes.as_slice(),
            bytes.len() as u64,
            0o644,
            0,
        ),
    }
}

/// Pack a selected list of relative paths under `root` into a zstd-compressed tar buffer.
pub fn pack_zstd_tar(root: &Path, paths: &[String]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    pack_zstd_tar_writer(root, paths, &mut out)?;
    Ok(out)
}

/// Synchronous `std::io::Write` adapter sending chunks into a bounded `tokio::sync::mpsc::Sender`
/// so zstd+tar archives stream directly into an HTTP response with constant memory.
pub struct ChannelWriter {
    tx: tokio::sync::mpsc::Sender<std::result::Result<bytes::Bytes, std::io::Error>>,
}

impl ChannelWriter {
    pub fn new(
        tx: tokio::sync::mpsc::Sender<std::result::Result<bytes::Bytes, std::io::Error>>,
    ) -> Self {
        Self { tx }
    }
}

impl Write for ChannelWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.tx
            .blocking_send(Ok(bytes::Bytes::copy_from_slice(buf)))
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "receiver closed"))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Safely extract a zstd-compressed tar archive from any `Read` stream into `dest`.
/// Rejects path traversal, absolute paths, and non-regular files while using constant memory.
pub fn unpack_zstd_tar_reader<R: Read>(dest: &Path, reader: R) -> Result<usize> {
    unpack_zstd_tar_reader_with(dest, reader, None)
}

/// [`unpack_zstd_tar_reader`] that writes through the symlinks `links` allows, where the
/// plain one refuses a symlinked parent directory and replaces a symlinked file.
pub fn unpack_zstd_tar_reader_with<R: Read>(
    dest: &Path,
    reader: R,
    links: Option<&LinkPolicy>,
) -> Result<usize> {
    Ok(unpack_zstd_tar_reader_filtered(dest, reader, links, None)?.written)
}

/// The entries a fetch may write: the paths the client asked the worker for, each of
/// which matches the client's fetch globs.
#[derive(Debug)]
pub struct FetchFilter {
    paths: HashSet<String>,
}

impl FetchFilter {
    /// Split the paths a worker offers into the ones to ask for (safe relative paths that
    /// match `globs` and are not temporary files of a write) and the ones refused.
    pub fn new(globs: &[String], offered: Vec<String>) -> Result<(Self, Vec<String>)> {
        let set = build_globset(globs)?;
        let (accepted, refused): (Vec<String>, Vec<String>) = offered.into_iter().partition(|p| {
            validate_relative_path(p)
                .is_ok_and(|rel| to_posix_rel(&rel) == *p && !is_part_file(&rel))
                && set.is_match(p)
        });
        Ok((
            Self {
                paths: accepted.into_iter().collect(),
            },
            refused,
        ))
    }

    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    /// The accepted paths, sorted.
    pub fn paths(&self) -> Vec<String> {
        let mut paths: Vec<String> = self.paths.iter().cloned().collect();
        paths.sort();
        paths
    }

    fn allows(&self, rel: &str) -> bool {
        self.paths.contains(rel)
    }
}

/// What an unpack wrote, the entries it skipped because a [`FetchFilter`] did not allow
/// them, and the files written over a symlink the policy follows but the user cannot
/// write through, which were replaced by the file.
#[derive(Debug, Default)]
pub struct UnpackReport {
    pub written: usize,
    pub skipped: Vec<String>,
    pub replaced_links: Vec<String>,
}

/// [`unpack_zstd_tar_reader_with`] that, given `only`, writes just the entries it allows
/// and reports the others as skipped, as it does any entry named like a temporary file.
/// Each file is written to a temporary file in its directory and renamed into place once
/// complete, so an interrupted stream leaves every path either as it was or fully
/// written. Directories are opened one by one without following links, except the ones
/// `links` allows for writing, which are opened from their allowed root and checked
/// again, so a path swapped for a link during the fetch cannot redirect a write. A
/// symlinked file the policy does not allow for writing is replaced by the file, never
/// written through. The mode is set on the open file, masked to the permission bits.
pub fn unpack_zstd_tar_reader_filtered<R: Read>(
    dest: &Path,
    reader: R,
    links: Option<&LinkPolicy>,
    only: Option<&FetchFilter>,
) -> Result<UnpackReport> {
    fs::create_dir_all(dest)
        .with_context(|| format!("failed to create extract dir {}", dest.display()))?;

    let decoder =
        zstd::stream::Decoder::new(reader).context("failed to initialize zstd decoder")?;
    let mut archive = tar::Archive::new(decoder);

    let mut report = UnpackReport::default();
    for entry in archive.entries().context("failed to read tar entries")? {
        let mut entry = entry.context("corrupt tar entry")?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let raw_path = entry
            .path()
            .context("invalid tar entry path")?
            .to_string_lossy()
            .into_owned();
        let rel = validate_relative_path(&raw_path)?;
        if is_part_file(&rel) || only.is_some_and(|f| !f.allows(&to_posix_rel(&rel))) {
            report.skipped.push(to_posix_rel(&rel));
            continue;
        }
        let out_path = dest.join(&rel);
        if let Some(policy) = links
            && fs::symlink_metadata(&out_path).is_ok_and(|m| m.file_type().is_symlink())
            && policy.allows(&out_path)
            && !policy.allows_write(&out_path)
        {
            report.replaced_links.push(to_posix_rel(&rel));
        }
        let mode = entry.header().mode().unwrap_or(0o644) & 0o777;
        let len = entry.size();
        write::write_entry(dest, &rel, links, &mut entry, len, mode)?;
        report.written += 1;
    }

    Ok(report)
}

/// The name prefix of the temporary files a write creates next to its target.
pub const PART_PREFIX: &str = ".relevo-part-";

/// How old a temporary file must be before a walk removes it as left over: no write of
/// one file takes that long.
const STALE_PART: std::time::Duration = std::time::Duration::from_secs(3600);

/// Whether the last component of `path` names a temporary file of a write.
pub fn is_part_file(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.starts_with(PART_PREFIX))
}

/// Whether a walk must skip `path` as a temporary file of a write. One older than an hour
/// is left over from a write that was killed, and is removed on the way.
fn skip_part_file(path: &Path) -> bool {
    if !is_part_file(path) {
        return false;
    }
    if let Ok(meta) = fs::symlink_metadata(path)
        && meta.is_file()
        && meta
            .modified()
            .ok()
            .and_then(|m| m.elapsed().ok())
            .is_some_and(|age| age > STALE_PART)
    {
        let _ = fs::remove_file(path);
    }
    true
}

/// Safely extract a zstd-compressed tar byte slice into `dest`.
pub fn unpack_zstd_tar(dest: &Path, compressed: &[u8]) -> Result<usize> {
    unpack_zstd_tar_reader(dest, compressed)
}

/// Synchronous `std::io::Read` adapter over a bounded `tokio::sync::mpsc::Receiver<Result<bytes::Bytes, String>>`
/// so Axum request bodies can stream directly into blocking zstd/tar extraction with constant memory.
pub struct ChannelReader {
    rx: tokio::sync::mpsc::Receiver<std::result::Result<bytes::Bytes, String>>,
    buf: bytes::Bytes,
}

impl ChannelReader {
    pub fn new(rx: tokio::sync::mpsc::Receiver<std::result::Result<bytes::Bytes, String>>) -> Self {
        Self {
            rx,
            buf: bytes::Bytes::new(),
        }
    }
}

impl Read for ChannelReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        while self.buf.is_empty() {
            match self.rx.blocking_recv() {
                Some(Ok(chunk)) => {
                    self.buf = chunk;
                }
                Some(Err(msg)) => {
                    return Err(std::io::Error::other(msg));
                }
                None => return Ok(0),
            }
        }
        let n = out.len().min(self.buf.len());
        out[..n].copy_from_slice(&self.buf[..n]);
        let _ = self.buf.split_to(n);
        Ok(n)
    }
}

/// Scan `root` for files matching any of `globs` (ignoring `.gitignore` so build outputs match).
/// Like [`build_manifest`], it never lists temporary files of writes and removes stale ones.
pub fn build_fetch_manifest(root: &Path, globs: &[String]) -> Result<Vec<ManifestEntry>> {
    build_fetch_manifest_with(root, globs, None)
}

/// [`build_fetch_manifest`] that also lists what lies behind the symlinks `links` allows.
pub fn build_fetch_manifest_with(
    root: &Path,
    globs: &[String],
    links: Option<&LinkPolicy>,
) -> Result<Vec<ManifestEntry>> {
    if globs.is_empty() || !root.exists() {
        return Ok(Vec::new());
    }
    let set = build_globset(globs)?;

    let mut walker = walker_for(root, links, false);
    walker
        .hidden(false)
        .git_ignore(false)
        .git_exclude(false)
        .git_global(false)
        .parents(false);

    let mut entries = Vec::new();
    for dent in walker.build() {
        let dent = match dent {
            Ok(d) => d,
            Err(_) => continue,
        };
        let path = dent.path();
        if path == root {
            continue;
        }
        let rel = match path.strip_prefix(root) {
            Ok(r) => r,
            Err(_) => continue,
        };
        let rel_str = to_posix_rel(rel);
        if skip_part_file(path) || !set.is_match(&rel_str) {
            continue;
        }
        let Some(meta) = synced_file_meta(path, dent.path_is_symlink(), links) else {
            continue;
        };
        let (mode, mtime) = file_mode_and_mtime(&meta);
        let blake3 = hash_file_blake3(path)?;
        entries.push(ManifestEntry {
            path: rel_str,
            size: meta.len(),
            mtime,
            mode,
            blake3,
        });
    }

    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(entries)
}

/// Compute which fetch files the client needs to download or remove.
pub fn diff_fetch_manifest(
    worker_files: &[ManifestEntry],
    local_files: &[ManifestEntry],
) -> FetchManifestResponse {
    let local_map: HashMap<&str, &ManifestEntry> =
        local_files.iter().map(|e| (e.path.as_str(), e)).collect();
    let worker_set: HashSet<&str> = worker_files.iter().map(|e| e.path.as_str()).collect();

    let mut needed = Vec::new();
    for wf in worker_files {
        match local_map.get(wf.path.as_str()) {
            Some(lf) if lf.blake3 == wf.blake3 && lf.mode == wf.mode => {}
            _ => needed.push(wf.path.clone()),
        }
    }

    let mut deleted = Vec::new();
    for lf in local_files {
        if !worker_set.contains(lf.path.as_str()) {
            deleted.push(lf.path.clone());
        }
    }

    FetchManifestResponse { needed, deleted }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn links_into_allowed_roots_are_followed_and_others_are_not() {
        use std::os::unix::fs::symlink;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("ws");
        let shared = tmp.path().join("shared");
        let outside = tmp.path().join("outside");
        for d in [&root, &shared.join("sub"), &outside] {
            fs::create_dir_all(d).unwrap();
        }
        fs::write(root.join("own.txt"), "own").unwrap();
        fs::write(shared.join("a.txt"), "shared a").unwrap();
        fs::write(shared.join("sub/b.txt"), "shared b").unwrap();
        fs::write(outside.join("secret.txt"), "secret").unwrap();
        symlink(&shared, root.join("libs")).unwrap();
        symlink(shared.join("a.txt"), root.join("one.txt")).unwrap();
        symlink(&outside, root.join("esc")).unwrap();
        symlink(outside.join("secret.txt"), root.join("esc.txt")).unwrap();
        // A link back up inside the allowed root, and one out of it.
        symlink(&shared, shared.join("loop")).unwrap();
        symlink(&outside, shared.join("out")).unwrap();

        let paths = |entries: &[ManifestEntry]| -> Vec<String> {
            entries.iter().map(|e| e.path.clone()).collect()
        };

        // Without a policy, no link is synced.
        let (plain, _) = build_manifest(&root, &[], false).unwrap();
        assert_eq!(paths(&plain), vec!["own.txt"]);

        // With one, links into the allowed root are synced as what they point to.
        let policy = LinkPolicy::new(std::slice::from_ref(&shared));
        let (followed, total) = build_manifest_with(&root, &[], false, Some(&policy)).unwrap();
        assert_eq!(
            paths(&followed),
            vec!["libs/a.txt", "libs/sub/b.txt", "one.txt", "own.txt"]
        );
        assert_eq!(
            total,
            ("own".len() + 2 * "shared a".len() + "shared b".len()) as u64
        );
        let one = followed.iter().find(|e| e.path == "one.txt").unwrap();
        assert_eq!(one.blake3, hash_file_blake3(&shared.join("a.txt")).unwrap());

        // Packing reads through the allowed links only; the archive holds plain files.
        let all: Vec<String> = [
            "own.txt",
            "one.txt",
            "libs/a.txt",
            "libs/sub/b.txt",
            "esc.txt",
            "esc/secret.txt",
        ]
        .iter()
        .map(|p| p.to_string())
        .collect();
        let mut with_links = Vec::new();
        pack_zstd_tar_writer_with(&root, &all, &mut with_links, Some(&policy)).unwrap();
        let unpacked = tempfile::tempdir().unwrap();
        assert_eq!(unpack_zstd_tar(unpacked.path(), &with_links).unwrap(), 4);
        assert_eq!(
            fs::read_to_string(unpacked.path().join("libs/sub/b.txt")).unwrap(),
            "shared b"
        );
        assert!(!unpacked.path().join("esc.txt").exists());
        assert!(!unpacked.path().join("esc/secret.txt").exists());
        // Without a policy (as on a worker), every path that crosses a link is left out.
        let plain_pack = pack_zstd_tar(&root, &all).unwrap();
        let unpacked_plain = tempfile::tempdir().unwrap();
        assert_eq!(
            unpack_zstd_tar(unpacked_plain.path(), &plain_pack).unwrap(),
            1
        );

        // Fetched outputs go through an allowed link, and only with the policy.
        let outputs = tempfile::tempdir().unwrap();
        fs::create_dir_all(outputs.path().join("libs/sub")).unwrap();
        fs::write(outputs.path().join("libs/sub/new.txt"), "built").unwrap();
        fs::write(outputs.path().join("one.txt"), "rebuilt").unwrap();
        let archive = pack_zstd_tar(
            outputs.path(),
            &["libs/sub/new.txt".to_string(), "one.txt".to_string()],
        )
        .unwrap();
        let err = unpack_zstd_tar(&root, &archive).unwrap_err();
        assert!(format!("{err:#}").contains("refusing to extract through symlink"));
        assert_eq!(
            unpack_zstd_tar_reader_with(&root, archive.as_slice(), Some(&policy)).unwrap(),
            2
        );
        assert_eq!(
            fs::read_to_string(shared.join("sub/new.txt")).unwrap(),
            "built"
        );
        assert!(
            fs::symlink_metadata(root.join("one.txt"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read_to_string(shared.join("a.txt")).unwrap(), "rebuilt");
        // A link out of the allowed roots is still refused.
        let esc_archive = {
            let src = tempfile::tempdir().unwrap();
            fs::create_dir_all(src.path().join("esc")).unwrap();
            fs::write(src.path().join("esc/secret.txt"), "overwritten").unwrap();
            pack_zstd_tar(src.path(), &["esc/secret.txt".to_string()]).unwrap()
        };
        assert!(unpack_zstd_tar_reader_with(&root, esc_archive.as_slice(), Some(&policy)).is_err());
        assert_eq!(
            fs::read_to_string(outside.join("secret.txt")).unwrap(),
            "secret"
        );

        // The fetch manifest sees through the same links.
        let fetch =
            build_fetch_manifest_with(&root, &["libs/**".to_string()], Some(&policy)).unwrap();
        assert!(paths(&fetch).contains(&"libs/sub/new.txt".to_string()));
        assert!(
            build_fetch_manifest(&root, &["libs/**".to_string()])
                .unwrap()
                .is_empty()
        );
    }

    /// A fetch that stops mid-stream leaves the previous output in place, not a truncated
    /// one, and no temporary file behind.
    #[test]
    fn interrupted_fetch_keeps_previous_output() {
        let src = tempfile::tempdir().unwrap();
        let mut data = Vec::with_capacity(4 << 20);
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        while data.len() < (4 << 20) {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            data.extend_from_slice(&x.to_le_bytes());
        }
        fs::create_dir_all(src.path().join("build/outputs")).unwrap();
        fs::write(src.path().join("build/outputs/app.apk"), &data).unwrap();
        let archive = pack_zstd_tar(src.path(), &["build/outputs/app.apk".to_string()]).unwrap();

        let dest = tempfile::tempdir().unwrap();
        fs::create_dir_all(dest.path().join("build/outputs")).unwrap();
        fs::write(
            dest.path().join("build/outputs/app.apk"),
            b"previous good apk",
        )
        .unwrap();

        struct Cut<'a> {
            data: &'a [u8],
            pos: usize,
            limit: usize,
        }
        impl Read for Cut<'_> {
            fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
                if self.pos >= self.limit {
                    return Err(std::io::Error::other("download stalled"));
                }
                let n = out.len().min(self.limit - self.pos);
                out[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
                self.pos += n;
                Ok(n)
            }
        }
        let res = unpack_zstd_tar_reader(
            dest.path(),
            Cut {
                data: &archive,
                pos: 0,
                limit: archive.len() / 2,
            },
        );
        assert!(res.is_err());
        let left = fs::read(dest.path().join("build/outputs/app.apk")).unwrap();
        assert_eq!(
            left.as_slice(),
            b"previous good apk",
            "interrupted fetch left {} bytes of a {}-byte file at the output path",
            left.len(),
            data.len()
        );
        let leftovers: Vec<_> = fs::read_dir(dest.path().join("build/outputs"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .filter(|n| n != "app.apk")
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }

    /// A fetch writes only the entries the client asked for, each matching its globs,
    /// never through a symlink it does not follow, with modes cut to the permission bits.
    #[cfg(unix)]
    #[test]
    fn fetch_writes_only_requested_files_without_following_links() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let archive_of = |entries: &[(&str, &[u8], u32)]| -> Vec<u8> {
            let mut enc = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
            {
                let mut b = tar::Builder::new(&mut enc);
                for (path, data, mode) in entries {
                    let mut h = tar::Header::new_gnu();
                    h.set_size(data.len() as u64);
                    h.set_mode(*mode);
                    h.set_entry_type(tar::EntryType::Regular);
                    b.append_data(&mut h, path, *data).unwrap();
                }
                b.finish().unwrap();
            }
            enc.finish().unwrap()
        };

        let globs = vec!["build/**/*.apk".to_string(), "link.apk".to_string()];
        let offered = [
            "build/out/app.apk",
            ".git/hooks/pre-commit",
            "link.apk",
            "../x.apk",
        ]
        .map(String::from)
        .to_vec();
        let (filter, refused) = FetchFilter::new(&globs, offered).unwrap();
        assert_eq!(refused, vec![".git/hooks/pre-commit", "../x.apk"]);
        assert_eq!(filter.paths(), vec!["build/out/app.apk", "link.apk"]);

        let tmp = tempfile::tempdir().unwrap();
        let dest = tmp.path().join("ws");
        let outside = tmp.path().join("outside");
        fs::create_dir_all(&dest).unwrap();
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("target.apk"), "untouched").unwrap();
        symlink(outside.join("target.apk"), dest.join("link.apk")).unwrap();

        let archive = archive_of(&[
            ("build/out/app.apk", b"apk", 0o6755),
            ("build/out/extra.apk", b"extra", 0o644),
            (".git/hooks/pre-commit", b"#!/bin/sh", 0o755),
            ("link.apk", b"fetched", 0o644),
        ]);
        let report =
            unpack_zstd_tar_reader_filtered(&dest, archive.as_slice(), None, Some(&filter))
                .unwrap();
        assert_eq!(report.written, 2);
        assert_eq!(
            report.skipped,
            vec!["build/out/extra.apk", ".git/hooks/pre-commit"]
        );
        assert!(!dest.join("build/out/extra.apk").exists());
        assert!(!dest.join(".git").exists());
        let mode = fs::metadata(dest.join("build/out/app.apk"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o7777, 0o755);
        // The link is replaced by the fetched file; what it pointed to is not touched.
        assert!(
            fs::symlink_metadata(dest.join("link.apk"))
                .unwrap()
                .is_file()
        );
        assert_eq!(
            fs::read_to_string(dest.join("link.apk")).unwrap(),
            "fetched"
        );
        assert_eq!(
            fs::read_to_string(outside.join("target.apk")).unwrap(),
            "untouched"
        );
    }

    /// Temporary files of writes are never listed, sent, asked for or written, and the
    /// walks remove the ones left over from a killed write, but not one being written.
    #[test]
    fn temporary_files_are_never_synced_and_stale_ones_are_swept() {
        let ws = tempfile::tempdir().unwrap();
        let out = ws.path().join("build/outputs");
        fs::create_dir_all(&out).unwrap();
        fs::write(out.join("app.apk"), "apk").unwrap();
        let stale = out.join(format!("{PART_PREFIX}stale"));
        let fresh = out.join(format!("{PART_PREFIX}fresh"));
        fs::write(&stale, "half").unwrap();
        fs::write(&fresh, "half").unwrap();
        let two_hours_ago = std::time::SystemTime::now() - std::time::Duration::from_secs(7200);
        File::options()
            .write(true)
            .open(&stale)
            .unwrap()
            .set_modified(two_hours_ago)
            .unwrap();

        let listed = build_fetch_manifest(ws.path(), &["build/**".to_string()]).unwrap();
        let paths: Vec<&str> = listed.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, vec!["build/outputs/app.apk"]);
        assert!(!stale.exists(), "a stale temporary file is swept");
        assert!(fresh.exists(), "a write in progress is left alone");

        fs::write(&stale, "half").unwrap();
        File::options()
            .write(true)
            .open(&stale)
            .unwrap()
            .set_modified(two_hours_ago)
            .unwrap();
        let (listed, _) = build_manifest(ws.path(), &[], false).unwrap();
        assert_eq!(listed.len(), 1);
        assert!(!stale.exists() && fresh.exists());

        // Even when asked for one, a worker does not send it and a client does not ask
        // for it or write it.
        let fresh_rel = format!("build/outputs/{PART_PREFIX}fresh");
        let archive = pack_zstd_tar(
            ws.path(),
            &["build/outputs/app.apk".to_string(), fresh_rel.clone()],
        )
        .unwrap();
        let dest = tempfile::tempdir().unwrap();
        assert_eq!(unpack_zstd_tar(dest.path(), &archive).unwrap(), 1);
        let (filter, refused) = FetchFilter::new(
            &["build/**".to_string()],
            vec!["build/outputs/app.apk".to_string(), fresh_rel.clone()],
        )
        .unwrap();
        assert_eq!(refused, vec![fresh_rel.clone()]);
        assert_eq!(filter.paths(), vec!["build/outputs/app.apk"]);
        let mut enc = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
        {
            let mut b = tar::Builder::new(&mut enc);
            let mut h = tar::Header::new_gnu();
            h.set_size(4);
            h.set_mode(0o644);
            h.set_entry_type(tar::EntryType::Regular);
            b.append_data(&mut h, &fresh_rel, &b"evil"[..]).unwrap();
            b.finish().unwrap();
        }
        let planted = enc.finish().unwrap();
        let report =
            unpack_zstd_tar_reader_filtered(dest.path(), planted.as_slice(), None, None).unwrap();
        assert_eq!(report.written, 0);
        assert_eq!(report.skipped, vec![fresh_rel]);
    }

    /// A link the policy follows but that points where the user cannot write is not
    /// written through: a linked file is replaced by the fetched file and reported, and a
    /// linked directory stops the fetch with a reason. Inputs behind it still sync up.
    #[cfg(unix)]
    #[test]
    fn links_into_read_only_directories_are_not_written_through() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().join("ws");
        let shared = tmp.path().join("shared");
        let locked = shared.join("locked");
        fs::create_dir_all(&ws).unwrap();
        fs::create_dir_all(&locked).unwrap();
        fs::write(locked.join("lib.txt"), "library").unwrap();
        symlink(locked.join("lib.txt"), ws.join("lib.txt")).unwrap();
        symlink(&locked, ws.join("vendor")).unwrap();
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o555)).unwrap();
        let policy = LinkPolicy::new(std::slice::from_ref(&shared));
        assert!(policy.allows(&ws.join("lib.txt")) && !policy.allows_write(&ws.join("lib.txt")));

        let (listed, _) = build_manifest_with(&ws, &[], false, Some(&policy)).unwrap();
        let paths: Vec<&str> = listed.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, vec!["lib.txt", "vendor/lib.txt"]);

        let src = tempfile::tempdir().unwrap();
        fs::create_dir_all(src.path().join("vendor")).unwrap();
        fs::write(src.path().join("lib.txt"), "rebuilt").unwrap();
        fs::write(src.path().join("vendor/new.txt"), "new").unwrap();
        let file_only = pack_zstd_tar(src.path(), &["lib.txt".to_string()]).unwrap();
        let report =
            unpack_zstd_tar_reader_filtered(&ws, file_only.as_slice(), Some(&policy), None)
                .unwrap();
        assert_eq!(report.replaced_links, vec!["lib.txt"]);
        assert!(fs::symlink_metadata(ws.join("lib.txt")).unwrap().is_file());
        assert_eq!(fs::read_to_string(ws.join("lib.txt")).unwrap(), "rebuilt");
        assert_eq!(
            fs::read_to_string(locked.join("lib.txt")).unwrap(),
            "library"
        );

        let into_dir = pack_zstd_tar(src.path(), &["vendor/new.txt".to_string()]).unwrap();
        let err = unpack_zstd_tar_reader_with(&ws, into_dir.as_slice(), Some(&policy)).unwrap_err();
        assert!(
            format!("{err:#}").contains("you cannot write where it points"),
            "{err:#}"
        );
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn manifest_diff_upload_and_delete_preserves_excluded_build_outputs() {
        let client_dir = tempfile::tempdir().unwrap();
        let worker_dir = tempfile::tempdir().unwrap();

        fs::create_dir_all(client_dir.path().join("src")).unwrap();
        fs::create_dir_all(client_dir.path().join("build/outputs")).unwrap();
        fs::write(client_dir.path().join("src/a.txt"), "hello").unwrap();
        fs::write(client_dir.path().join("src/b.txt"), "world").unwrap();
        fs::write(client_dir.path().join("build/outputs/local.bin"), "ignored").unwrap();

        // Pre-populate worker with excluded build cache that must survive sync.
        fs::create_dir_all(worker_dir.path().join("build/classes")).unwrap();
        fs::write(worker_dir.path().join("build/classes/warm.class"), "warm").unwrap();

        let excludes = vec!["build/**".to_string()];
        let (manifest, bytes) = build_manifest(client_dir.path(), &excludes, false).unwrap();
        assert_eq!(manifest.len(), 2);
        assert_eq!(bytes, 10);

        let diff1 = diff_workspace_manifest(worker_dir.path(), &manifest, &excludes, 100).unwrap();
        assert_eq!(diff1.needed, vec!["src/a.txt", "src/b.txt"]);
        assert_eq!(diff1.deleted, 0);

        // Pack and unpack needed files.
        let archive = pack_zstd_tar(client_dir.path(), &diff1.needed).unwrap();
        let extracted = unpack_zstd_tar(worker_dir.path(), &archive).unwrap();
        assert_eq!(extracted, 2);

        // Second diff with unchanged files needs nothing.
        let diff2 = diff_workspace_manifest(worker_dir.path(), &manifest, &excludes, 200).unwrap();
        assert!(diff2.needed.is_empty());
        assert_eq!(diff2.deleted, 0);

        // Modify a.txt and delete b.txt on client.
        fs::write(client_dir.path().join("src/a.txt"), "hello updated").unwrap();
        fs::remove_file(client_dir.path().join("src/b.txt")).unwrap();
        let (manifest2, _) = build_manifest(client_dir.path(), &excludes, false).unwrap();
        let diff3 = diff_workspace_manifest(worker_dir.path(), &manifest2, &excludes, 300).unwrap();
        assert_eq!(diff3.needed, vec!["src/a.txt"]);
        assert_eq!(diff3.deleted, 1);
        assert!(!worker_dir.path().join("src/b.txt").exists());
        // Excluded build output on worker must still exist!
        assert!(worker_dir.path().join("build/classes/warm.class").exists());
    }

    #[test]
    fn manifest_diff_keeps_gitignored_files_generated_on_worker() {
        let client_dir = tempfile::tempdir().unwrap();
        let worker_dir = tempfile::tempdir().unwrap();

        for dir in [client_dir.path(), worker_dir.path()] {
            fs::create_dir_all(dir.join(".git")).unwrap();
            fs::write(dir.join(".gitignore"), "generated/\n").unwrap();
            fs::create_dir_all(dir.join("src")).unwrap();
            fs::write(dir.join("src/a.txt"), "hello").unwrap();
        }
        // A build on the worker generated files in a gitignored folder outside build/.
        fs::create_dir_all(worker_dir.path().join("app/src/release/generated/profiles")).unwrap();
        fs::write(
            worker_dir
                .path()
                .join("app/src/release/generated/profiles/baseline-prof.txt"),
            "profile",
        )
        .unwrap();
        // A tracked file removed on the client must still be deleted on the worker.
        fs::write(worker_dir.path().join("src/stale.txt"), "stale").unwrap();

        let excludes = vec![".git/**".to_string()];
        let (manifest, _) = build_manifest(client_dir.path(), &excludes, true).unwrap();
        let diff = diff_workspace_manifest(worker_dir.path(), &manifest, &excludes, 100).unwrap();

        assert_eq!(diff.deleted, 1);
        assert!(!worker_dir.path().join("src/stale.txt").exists());
        assert!(
            worker_dir
                .path()
                .join("app/src/release/generated/profiles/baseline-prof.txt")
                .exists()
        );
    }

    #[test]
    fn fetch_manifest_diffs_build_outputs() {
        let worker_dir = tempfile::tempdir().unwrap();
        let client_dir = tempfile::tempdir().unwrap();

        fs::create_dir_all(worker_dir.path().join("app/build/outputs/apk")).unwrap();
        fs::write(
            worker_dir.path().join("app/build/outputs/apk/app.apk"),
            "apk-bytes-v2",
        )
        .unwrap();

        fs::create_dir_all(client_dir.path().join("app/build/outputs/apk")).unwrap();
        fs::write(
            client_dir.path().join("app/build/outputs/apk/app.apk"),
            "apk-bytes-v1",
        )
        .unwrap();
        fs::write(
            client_dir.path().join("app/build/outputs/apk/stale.apk"),
            "old",
        )
        .unwrap();

        let globs = vec!["**/build/outputs/**".to_string()];
        let w_files = build_fetch_manifest(worker_dir.path(), &globs).unwrap();
        let l_files = build_fetch_manifest(client_dir.path(), &globs).unwrap();
        let diff = diff_fetch_manifest(&w_files, &l_files);
        assert_eq!(diff.needed, vec!["app/build/outputs/apk/app.apk"]);
        assert_eq!(diff.deleted, vec!["app/build/outputs/apk/stale.apk"]);
    }

    fn git(dir: &Path, args: &[&str]) {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn a_worktree_carries_a_self_contained_git_and_never_its_original_files() {
        let tmp = tempfile::tempdir().unwrap();
        let main = tmp.path().join("main");
        fs::create_dir_all(&main).unwrap();
        git(&main, &["init", "-q", "-b", "main"]);
        fs::write(main.join("a.txt"), "a").unwrap();
        git(&main, &["add", "a.txt"]);
        git(&main, &["commit", "-q", "-m", "a"]);
        git(
            &main,
            &[
                "remote",
                "add",
                "origin",
                "https://u:secret@example.com/r.git",
            ],
        );
        fs::write(main.join(".git/hooks/pre-commit"), "#!/bin/sh\n").unwrap();
        let wt = tmp.path().join("wt");
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "feature",
                wt.to_str().unwrap(),
            ],
        );
        git(&main, &["pack-refs", "--all"]);

        let (manifest, _) = build_manifest(&wt, &[], true).unwrap();
        let paths: Vec<&str> = manifest.iter().map(|e| e.path.as_str()).collect();
        for expected in [
            ".git/HEAD",
            ".git/config",
            ".git/index",
            ".git/packed-refs",
            ".git/refs/.relevo-keep",
            ".git/objects/.relevo-keep",
            "a.txt",
        ] {
            assert!(
                paths.contains(&expected),
                "{expected} missing from {paths:?}"
            );
        }
        assert!(
            paths
                .iter()
                .any(|p| p.starts_with(".git/objects/") && !p.ends_with(".relevo-keep"))
        );
        assert!(
            !paths
                .iter()
                .any(|p| p.contains("hooks") || p.contains("worktrees"))
        );

        // The upload takes `.git/` from the carried repository only: the config is the
        // minimal one, and a path the manifest never listed is refused.
        let archive = |paths: &[&str]| {
            let mut out = Vec::new();
            let paths: Vec<String> = paths.iter().map(|p| p.to_string()).collect();
            pack_zstd_tar_writer_with(&wt, &paths, &mut out, None).map(|_| out)
        };
        let dest = tempfile::tempdir().unwrap();
        unpack_zstd_tar(dest.path(), &archive(&[".git/config"]).unwrap()).unwrap();
        let config = fs::read_to_string(dest.path().join(".git/config")).unwrap();
        assert!(
            !config.contains("secret") && !config.contains("origin"),
            "{config}"
        );
        assert!(archive(&[".git/hooks/pre-commit"]).is_err());
        assert!(archive(&[".git/worktrees/wt/HEAD"]).is_err());
        // Spellings of the original config a worker could ask for are refused too.
        assert!(archive(&["./.git/config"]).is_ok());
        let dest = tempfile::tempdir().unwrap();
        unpack_zstd_tar(dest.path(), &archive(&["./.git/config"]).unwrap()).unwrap();
        let config = fs::read_to_string(dest.path().join(".git/config")).unwrap();
        assert!(!config.contains("secret"), "{config}");
        assert!(archive(&[".GIT/config"]).is_err());
    }
}
