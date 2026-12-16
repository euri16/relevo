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
/// a policy).
fn walker_for(root: &Path, links: Option<&LinkPolicy>) -> WalkBuilder {
    let mut walker = WalkBuilder::new(root);
    let links = links.filter(|p| !p.is_empty()).cloned();
    walker.follow_links(links.is_some());
    if let Some(policy) = links {
        walker.filter_entry(move |e| !e.path_is_symlink() || policy.allows(e.path()));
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

    let mut walker = walker_for(root, links);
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
        if exclude_set.is_match(&rel_str) {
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

    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok((entries, total_bytes))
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

    // Walk existing workspace files and delete stale non-excluded files.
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
        if exclude_set.is_match(&rel_str) {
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
    pack_zstd_tar_writer_with(root, paths, writer, None)
}

/// [`pack_zstd_tar_writer`] that reads through the symlinks `links` allows.
pub fn pack_zstd_tar_writer_with<W: Write>(
    root: &Path,
    paths: &[String],
    writer: W,
    links: Option<&LinkPolicy>,
) -> Result<()> {
    let mut encoder =
        zstd::stream::Encoder::new(writer, 3).context("failed to initialize zstd encoder")?;
    {
        let mut tar_builder = tar::Builder::new(&mut encoder);
        tar_builder.follow_symlinks(false);
        for rel_str in paths {
            let rel = validate_relative_path(rel_str)?;
            if !crosses_only_allowed_links(links, root, &rel) {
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
            let mut header = tar::Header::new_gnu();
            header.set_size(meta.len());
            header.set_mode(mode);
            header.set_mtime(mtime.max(0) as u64);
            header.set_entry_type(tar::EntryType::Regular);
            header.set_cksum();
            tar_builder
                .append_data(&mut header, &rel, &mut f)
                .with_context(|| format!("failed to append {} to tar", rel.display()))?;
        }
        tar_builder
            .finish()
            .context("failed to finish tar stream")?;
    }
    encoder.finish().context("failed to finish zstd stream")?;
    Ok(())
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
    fs::create_dir_all(dest)
        .with_context(|| format!("failed to create extract dir {}", dest.display()))?;

    let decoder =
        zstd::stream::Decoder::new(reader).context("failed to initialize zstd decoder")?;
    let mut archive = tar::Archive::new(decoder);

    let mut count = 0usize;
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
        let out_path = dest.join(&rel);

        // Ensure no ancestor inside `dest` is a symlink, unless the policy allows it.
        let mut cur = dest.to_path_buf();
        if let Some(parent) = rel.parent() {
            for comp in parent.components() {
                cur.push(comp);
                if let Ok(m) = fs::symlink_metadata(&cur)
                    && m.file_type().is_symlink()
                    && !links.is_some_and(|p| p.allows(&cur))
                {
                    anyhow::bail!("refusing to extract through symlink {}", cur.display());
                }
            }
            fs::create_dir_all(&cur)?;
        }

        if let Ok(m) = fs::symlink_metadata(&out_path)
            && m.file_type().is_symlink()
            && !(links.is_some_and(|p| p.allows(&out_path))
                && fs::metadata(&out_path).is_ok_and(|t| t.is_file()))
        {
            fs::remove_file(&out_path)?;
        }

        let mode = entry.header().mode().unwrap_or(0o644) & 0o777;
        let mut out_file = File::create(&out_path)
            .with_context(|| format!("failed to create {}", out_path.display()))?;
        std::io::copy(&mut entry, &mut out_file)?;
        out_file.flush()?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&out_path, fs::Permissions::from_mode(mode));
        }

        count += 1;
    }

    Ok(count)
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

    let mut walker = walker_for(root, links);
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
        if !set.is_match(&rel_str) {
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
}
