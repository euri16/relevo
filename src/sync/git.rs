//! The git repository a workspace carries to a worker. A build that asks git about its
//! checkout (`git rev-parse`, `rev-list --count`, `describe`, `log`, `status`) needs a
//! complete repository in the worker's workspace, whatever the client's layout: a plain
//! clone, a linked worktree (whose `.git` is a file naming a git directory elsewhere), or
//! a clone that borrows objects from another repository through `objects/info/alternates`
//! (`git clone --shared` or `--reference`). The client resolves that layout and lists the
//! files of one self-contained `.git`: `HEAD` and the index of this checkout, every ref
//! (loose and packed), every object (loose and packed, its alternates' included) and a
//! minimal config relevo writes itself, since the original can hold credentials in remote
//! URLs and commands in its settings. Hooks, reflogs, LFS objects, submodules and the
//! other worktrees stay behind. Packs never change once written, so after the first sync
//! only new objects, refs and the index move.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

/// The name of the git directory (or gitfile) at the root of a workspace.
pub const DOT_GIT: &str = ".git";

/// How deep alternates may chain, as git allows.
const MAX_ALTERNATE_DEPTH: usize = 5;

/// How deep a ref directory may nest before the walk stops.
const MAX_REF_DEPTH: usize = 32;

/// An empty file that keeps a directory in the carried `.git` when nothing else would:
/// workers sync regular files only, and git refuses a `.git` without `refs/` or
/// `objects/` (a repository whose refs are all packed has no file under `refs/`). Git
/// skips names starting with a dot when it reads loose refs.
const KEEP: &str = ".relevo-keep";

/// Ref namespaces that belong to one worktree: a linked worktree keeps its own in its git
/// directory, and those of the main worktree, in the common directory, are not its.
const PER_WORKTREE_REFS: [&str; 3] = ["bisect", "worktree", "rewritten"];

/// `core` settings that describe how the working tree maps to the index, copied from the
/// original config. Nothing here holds a secret or names a command.
const CORE_KEYS: [&str; 8] = [
    "filemode",
    "symlinks",
    "ignorecase",
    "precomposeunicode",
    "autocrlf",
    "eol",
    "checkstat",
    "trustctime",
];

/// Repository extensions git needs to read the repository's format at all.
const EXTENSION_KEYS: [&str; 3] = ["objectformat", "compatobjectformat", "refstorage"];

/// Where the bytes of one file of the carried `.git` come from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GitSource {
    /// A regular file of the client's repository.
    File(PathBuf),
    /// Content relevo writes: the minimal config and the directory placeholders.
    Bytes(Vec<u8>),
}

/// The files of the self-contained `.git` a workspace carries, by workspace-relative path
/// (`.git/HEAD`, `.git/objects/pack/pack-1234.pack`).
#[derive(Debug, Clone, Default)]
pub struct GitWorkspace {
    files: BTreeMap<String, GitSource>,
}

/// Whether the normalized workspace-relative POSIX path `rel` lies in the workspace's
/// `.git`. The name is compared without case, as a case-insensitive file system (macOS by
/// default) opens `.GIT/config` as `.git/config`.
pub fn is_git_path(rel: &str) -> bool {
    rel.split('/')
        .next()
        .is_some_and(|first| first.eq_ignore_ascii_case(DOT_GIT))
}

impl GitWorkspace {
    /// The `.git` to carry for the workspace at `root`, or `None` when `root` has no usable
    /// one: no `.git`, a `.git` that is a symlink, a git directory without `HEAD` or owned
    /// by another user (which git itself refuses), or a linked worktree of a repository
    /// that stores refs in reftable, whose refs cannot be merged into one directory.
    pub fn resolve(root: &Path) -> Option<Self> {
        resolve(root, crate::security::current_uid())
    }

    /// Where the bytes of `rel` come from, if it is part of the carried `.git`.
    pub fn get(&self, rel: &str) -> Option<&GitSource> {
        self.files.get(rel)
    }

    /// Every file of the carried `.git`, in path order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &GitSource)> {
        self.files.iter().map(|(rel, src)| (rel.as_str(), src))
    }

    fn add_file(&mut self, rel: String, path: PathBuf) {
        if is_regular_file(&path) {
            self.files.entry(rel).or_insert(GitSource::File(path));
        }
    }
}

fn resolve(root: &Path, uid: u32) -> Option<GitWorkspace> {
    let dotgit = root.join(DOT_GIT);
    let meta = fs::symlink_metadata(&dotgit).ok()?;
    let git_dir = if meta.is_dir() {
        dotgit
    } else if meta.is_file() {
        read_gitfile(&dotgit, root)?
    } else {
        return None;
    };
    if !is_regular_file(&git_dir.join("HEAD")) {
        return None;
    }
    let common_dir = read_commondir(&git_dir).unwrap_or_else(|| git_dir.clone());
    if !owned_dir(&git_dir, uid) || !owned_dir(&common_dir, uid) {
        return None;
    }
    let linked = fs::canonicalize(&git_dir).ok()? != fs::canonicalize(&common_dir).ok()?;
    let config = RepoConfig::read(&common_dir.join("config"));
    let reftable = config
        .extensions
        .iter()
        .any(|(k, v)| k == "refstorage" && v.eq_ignore_ascii_case("reftable"));
    if reftable && linked {
        return None;
    }

    let mut ws = GitWorkspace::default();
    let git = |rel: &str| format!("{DOT_GIT}/{rel}");

    // This checkout's own files.
    ws.add_file(git("HEAD"), git_dir.join("HEAD"));
    ws.add_file(git("index"), git_dir.join("index"));
    if let Ok(entries) = fs::read_dir(&git_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            // A split index keeps most entries in a shared file next to it.
            if name.starts_with("sharedindex.") {
                ws.add_file(git(&name), entry.path());
            }
        }
    }
    ws.files.insert(
        git("config"),
        GitSource::Bytes(config.minimal().into_bytes()),
    );

    // Shared files of the repository.
    for rel in ["packed-refs", "shallow", "info/exclude", "info/attributes"] {
        ws.add_file(git(rel), common_dir.join(rel));
    }

    // Refs: a linked worktree's own namespaces first, then the shared ones.
    if linked {
        add_tree(&mut ws, &git_dir.join("refs"), &git("refs"), &[], 0);
    }
    let skip: &[&str] = if linked { &PER_WORKTREE_REFS } else { &[] };
    add_tree(&mut ws, &common_dir.join("refs"), &git("refs"), skip, 0);
    if reftable {
        add_tree(
            &mut ws,
            &common_dir.join("reftable"),
            &git("reftable"),
            &[],
            0,
        );
    }

    // Objects, the alternates' included, all in the one object directory.
    let mut seen = HashSet::new();
    add_objects(&mut ws, &common_dir.join("objects"), &mut seen, 0);

    for dir in ["refs", "objects"] {
        ws.files
            .insert(git(&format!("{dir}/{KEEP}")), GitSource::Bytes(Vec::new()));
    }
    Some(ws)
}

/// The git directory a gitfile (`gitdir: <path>`) names, relative paths taken from `root`.
fn read_gitfile(path: &Path, root: &Path) -> Option<PathBuf> {
    let text = read_small(path)?;
    let target = text.lines().next()?.strip_prefix("gitdir:")?.trim();
    (!target.is_empty()).then(|| root.join(target))
}

/// The common directory a linked worktree's git directory names in `commondir`.
fn read_commondir(git_dir: &Path) -> Option<PathBuf> {
    let text = read_small(&git_dir.join("commondir"))?;
    let target = text.lines().next()?.trim();
    (!target.is_empty()).then(|| git_dir.join(target))
}

/// A small text file (gitfiles, `commondir`, `alternates`, config), read only when it is a
/// regular file.
fn read_small(path: &Path) -> Option<String> {
    const LIMIT: u64 = 1024 * 1024;
    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.is_file() || meta.len() > LIMIT {
        return None;
    }
    fs::read_to_string(path).ok()
}

fn is_regular_file(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| m.is_file())
}

#[cfg(unix)]
fn owned_dir(path: &Path, uid: u32) -> bool {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(path).is_ok_and(|m| m.is_dir() && m.uid() == uid)
}

#[cfg(not(unix))]
fn owned_dir(path: &Path, _uid: u32) -> bool {
    fs::metadata(path).is_ok_and(|m| m.is_dir())
}

/// Every regular file below `src` at `prefix/<relative path>`, leaving out symlinks, lock
/// files and the top-level names in `skip`. A path listed already keeps its first source.
fn add_tree(ws: &mut GitWorkspace, src: &Path, prefix: &str, skip: &[&str], depth: usize) {
    if depth > MAX_REF_DEPTH {
        return;
    }
    let Ok(entries) = fs::read_dir(src) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".lock") || (depth == 0 && skip.contains(&name.as_str())) {
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(entry.path()) else {
            continue;
        };
        let rel = format!("{prefix}/{name}");
        if meta.is_dir() {
            add_tree(ws, &entry.path(), &rel, &[], depth + 1);
        } else if meta.is_file() {
            ws.files.entry(rel).or_insert(GitSource::File(entry.path()));
        }
    }
}

/// The loose objects and packs of the object directory `dir` and of its alternates, at
/// `.git/objects/...`. Indexes that describe one object directory as a whole (commit-graph,
/// multi-pack-index, bitmaps) stay behind: git works without them, and they would be wrong
/// for the merged directory.
fn add_objects(ws: &mut GitWorkspace, dir: &Path, seen: &mut HashSet<PathBuf>, depth: usize) {
    let Ok(canonical) = fs::canonicalize(dir) else {
        return;
    };
    if !seen.insert(canonical) {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !fs::symlink_metadata(entry.path()).is_ok_and(|m| m.is_dir()) {
            continue;
        }
        if name.len() == 2 && name.bytes().all(|b| b.is_ascii_hexdigit()) {
            for object in fs::read_dir(entry.path()).into_iter().flatten().flatten() {
                let file = object.file_name().to_string_lossy().into_owned();
                if matches!(file.len(), 38 | 62) && file.bytes().all(|b| b.is_ascii_hexdigit()) {
                    ws.add_file(format!("{DOT_GIT}/objects/{name}/{file}"), object.path());
                }
            }
        } else if name == "pack" {
            for pack in fs::read_dir(entry.path()).into_iter().flatten().flatten() {
                let file = pack.file_name().to_string_lossy().into_owned();
                if file.starts_with("pack-")
                    && [".pack", ".idx", ".rev"]
                        .iter()
                        .any(|ext| file.ends_with(ext))
                {
                    ws.add_file(format!("{DOT_GIT}/objects/pack/{file}"), pack.path());
                }
            }
        }
    }
    if depth >= MAX_ALTERNATE_DEPTH {
        return;
    }
    let Some(alternates) = read_small(&dir.join("info/alternates")) else {
        return;
    };
    for line in alternates.lines() {
        let line = line.trim_end();
        // Comments, and C-quoted paths git writes only for unusual names.
        if line.is_empty() || line.starts_with('#') || line.starts_with('"') {
            continue;
        }
        add_objects(ws, &dir.join(line), seen, depth + 1);
    }
}

/// The few settings of a repository's config the carried `.git` keeps.
#[derive(Debug, Default)]
struct RepoConfig {
    format_version: u32,
    core: Vec<(String, String)>,
    extensions: Vec<(String, String)>,
}

impl RepoConfig {
    /// Read the settings relevo keeps from the config at `path`; a missing or unreadable
    /// config keeps none. Values are kept only when they are plain words, so nothing read
    /// can change the shape of the config written from them.
    fn read(path: &Path) -> Self {
        let mut cfg = Self::default();
        let Some(text) = read_small(path) else {
            return cfg;
        };
        let mut section = None::<String>;
        for raw in text.lines() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
                continue;
            }
            if let Some(header) = line.strip_prefix('[') {
                let name = header.split(']').next().unwrap_or("").trim();
                // A subsection (`[remote "origin"]`, `[core.x]`) is never one relevo keeps.
                section = (!name.contains([' ', '"', '.'])).then(|| name.to_ascii_lowercase());
                continue;
            }
            let Some(section) = section.as_deref() else {
                continue;
            };
            let (key, value) = match line.split_once('=') {
                Some((k, v)) => (k.trim(), unquote(v)),
                None => (line, "true".to_string()),
            };
            let key = key.to_ascii_lowercase();
            if !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            {
                continue;
            }
            let list = match section {
                "core" if key == "repositoryformatversion" => {
                    cfg.format_version = value.parse().unwrap_or(0);
                    continue;
                }
                "core" if CORE_KEYS.contains(&key.as_str()) => &mut cfg.core,
                "extensions" if EXTENSION_KEYS.contains(&key.as_str()) => &mut cfg.extensions,
                _ => continue,
            };
            list.retain(|(k, _)| *k != key);
            list.push((key, value));
        }
        cfg
    }

    /// The config written in the carried `.git`.
    fn minimal(&self) -> String {
        let mut out = format!(
            "[core]\n\trepositoryformatversion = {}\n\tbare = false\n",
            self.format_version
        );
        for (key, value) in &self.core {
            out.push_str(&format!("\t{key} = {value}\n"));
        }
        if !self.extensions.is_empty() {
            out.push_str("[extensions]\n");
            for (key, value) in &self.extensions {
                out.push_str(&format!("\t{key} = {value}\n"));
            }
        }
        out
    }
}

/// A config value without its trailing comment and surrounding quotes.
fn unquote(raw: &str) -> String {
    let mut out = String::new();
    let mut quoted = false;
    for c in raw.trim().chars() {
        match c {
            '"' => quoted = !quoted,
            '#' | ';' if !quoted => break,
            _ => out.push(c),
        }
    }
    out.trim().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn git_paths() {
        assert!(is_git_path(".git"));
        assert!(is_git_path(".git/HEAD"));
        assert!(is_git_path(".GIT/config"));
        assert!(!is_git_path(".github/workflows/ci.yml"));
        assert!(!is_git_path("app/.git/HEAD"));
    }

    #[test]
    fn minimal_config_keeps_only_format_and_checkout_settings() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("config");
        fs::write(
            &path,
            "[core]\n\trepositoryformatversion = 1\n\tfilemode = true\n\tbare = false\n\
             \tfsmonitor = /tmp/run-me\n\thooksPath = /tmp/hooks\n\tautocrlf = input ; why\n\
             [extensions]\n\tobjectFormat = sha256\n\tworktreeConfig = true\n\
             [remote \"origin\"]\n\turl = https://user:secret@example.com/repo.git\n\
             [credential]\n\thelper = store\n[core \"x\"]\n\tfilemode = false\n",
        )
        .unwrap();
        let written = RepoConfig::read(&path).minimal();
        assert_eq!(
            written,
            "[core]\n\trepositoryformatversion = 1\n\tbare = false\n\tfilemode = true\n\
             \tautocrlf = input\n[extensions]\n\tobjectformat = sha256\n"
        );
        assert!(!written.contains("secret"));
        assert_eq!(
            RepoConfig::read(&tmp.path().join("missing")).minimal(),
            "[core]\n\trepositoryformatversion = 0\n\tbare = false\n"
        );
    }

    #[test]
    fn no_git_or_a_symlinked_one_carries_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(GitWorkspace::resolve(tmp.path()).is_none());
        fs::create_dir_all(tmp.path().join(".git")).unwrap();
        // A `.git` without HEAD is not a repository.
        assert!(GitWorkspace::resolve(tmp.path()).is_none());
        #[cfg(unix)]
        {
            let other = tempfile::tempdir().unwrap();
            fs::write(other.path().join("HEAD"), "ref: refs/heads/main\n").unwrap();
            let ws = tmp.path().join("ws");
            fs::create_dir_all(&ws).unwrap();
            std::os::unix::fs::symlink(other.path(), ws.join(".git")).unwrap();
            assert!(GitWorkspace::resolve(&ws).is_none());
        }
    }
}
