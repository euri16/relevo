//! Commands that can only run where they were typed, because something they need is never
//! sent to a worker: packages in a git-ignored `node_modules`, a virtual environment, or a
//! path outside the workspace. The client keeps them on its own worker instead of letting
//! them fail on another one.
//!
//! This looks only at the command line and at what is on disk, so it misses what a script
//! needs. The coordinator covers that case after one failure (see
//! [`crate::store::Store::unfit_workers`]).

use std::path::{Component, Path, PathBuf};

use crate::protocol::ManifestEntry;

/// Programs that run or install the packages of a `node_modules` folder.
const NODE_PROGRAMS: &[&str] = &[
    "astro",
    "bun",
    "bunx",
    "corepack",
    "eslint",
    "jest",
    "next",
    "node",
    "npm",
    "npx",
    "nx",
    "playwright",
    "pnpm",
    "pnpx",
    "tsc",
    "tsx",
    "turbo",
    "vite",
    "vitest",
    "yarn",
];

const NODE_INSTALLERS: &[&str] = &["bun", "npm", "pnpm", "yarn"];

const INSTALL_VERBS: &[&str] = &[
    "add",
    "ci",
    "dedupe",
    "i",
    "install",
    "link",
    "remove",
    "rm",
    "uninstall",
    "up",
    "update",
    "upgrade",
];

/// Places every machine has its own copy of.
const SYSTEM_DIRS: &[&str] = &[
    "/bin", "/dev", "/etc", "/lib", "/lib64", "/nix", "/opt", "/proc", "/sbin", "/sys", "/usr",
];

/// Why `command`, run in `dir`, has to stay on this machine, or `None` when nothing says
/// so. `sent` is what a worker would receive. Gradle builds are never kept: their init
/// script takes care of what they need.
pub fn stays_here(
    kind: &str,
    command: &[String],
    dir: &Path,
    sent: &[ManifestEntry],
) -> Option<String> {
    if kind == "gradle" {
        return None;
    }
    let command = without_env_prefix(command);
    let (program, args) = command.split_first()?;
    let name = program.rsplit('/').next().unwrap_or(program);

    if NODE_PROGRAMS.contains(&name) {
        if NODE_INSTALLERS.contains(&name) && installs_packages(name, args) {
            return Some(format!(
                "{name} installs packages, which would stay on the worker"
            ));
        }
        let travels = sent
            .iter()
            .any(|e| e.path.split('/').any(|part| part == "node_modules"));
        if !travels && in_project(dir, "node_modules") {
            return Some(format!(
                "{name} needs node_modules, which is not sent to workers"
            ));
        }
    }

    command
        .iter()
        .find_map(|token| local_path(token, dir))
        .map(|path| format!("uses {}, which is not sent to workers", path.display()))
}

/// `command` without a leading `env`, its options and its `NAME=value` settings.
fn without_env_prefix(command: &[String]) -> &[String] {
    if command.first().map(String::as_str) != Some("env") {
        return command;
    }
    let mut i = 1;
    while let Some(token) = command.get(i) {
        match token.as_str() {
            "-u" | "--unset" | "-C" | "--chdir" => i += 2,
            t if t.starts_with('-') || t.contains('=') => i += 1,
            _ => break,
        }
    }
    command.get(i..).unwrap_or_default()
}

fn installs_packages(program: &str, args: &[String]) -> bool {
    match args.iter().find(|a| !a.starts_with('-')) {
        Some(verb) => INSTALL_VERBS.contains(&verb.as_str()),
        // `yarn` alone installs.
        None => program == "yarn" && args.is_empty(),
    }
}

/// Whether `dir` or a folder above it, up to the root of its git repository, has a folder
/// called `name`.
fn in_project(dir: &Path, name: &str) -> bool {
    for folder in dir.ancestors() {
        if folder.join(name).is_dir() {
            return true;
        }
        if folder.join(".git").exists() {
            return false;
        }
    }
    false
}

/// The path `token` names (whole, or after the `=` of an option) when it exists here and a
/// worker has nothing at it: an absolute path outside the system's folders, which not even
/// the workspace keeps on a worker, or a relative one that leaves the workspace.
fn local_path(token: &str, dir: &Path) -> Option<PathBuf> {
    let value = match token.split_once('=') {
        Some((option, value)) if !option.contains('/') => value,
        _ => token,
    };
    let path = Path::new(value);
    if path.is_absolute() {
        let own = path.components().count() > 2
            && !SYSTEM_DIRS.iter().any(|system| path.starts_with(system));
        return (own && path.exists()).then(|| path.to_path_buf());
    }
    let mut depth = 0i32;
    let mut leaves = false;
    for part in path.components() {
        match part {
            Component::ParentDir => depth -= 1,
            Component::Normal(_) => depth += 1,
            _ => {}
        }
        leaves |= depth < 0;
    }
    (leaves && dir.join(path).exists()).then(|| path.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(command: &str) -> Vec<String> {
        command.split_whitespace().map(str::to_string).collect()
    }

    fn entry(path: &str) -> ManifestEntry {
        ManifestEntry {
            path: path.to_string(),
            size: 1,
            mtime: 0,
            mode: 0o644,
            blake3: String::new(),
        }
    }

    /// A repository with an app in `web/` and packages at its root.
    fn monorepo() -> (tempfile::TempDir, PathBuf) {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join(".git")).unwrap();
        std::fs::create_dir_all(root.path().join("node_modules/.bin")).unwrap();
        let app = root.path().join("web");
        std::fs::create_dir_all(app.join("src")).unwrap();
        (root, app)
    }

    #[test]
    fn node_commands_stay_with_their_packages() {
        let (_root, app) = monorepo();
        let why = |c: &str| stays_here("default", &words(c), &app, &[entry("package.json")]);
        for command in [
            "pnpm run build",
            "npx vitest run",
            "env -u CI NODE_ENV=test node server.js",
            "./node_modules/.bin/tsc --noEmit",
        ] {
            let why = why(command).unwrap_or_else(|| panic!("{command} would leave"));
            assert!(why.contains("needs node_modules"), "{command}: {why}");
        }
        assert!(why("cargo test").is_none());
        assert!(why("make all").is_none());
        assert!(stays_here("gradle", &words("node x.js"), &app, &[]).is_none());
    }

    #[test]
    fn node_commands_may_leave_without_local_packages_or_when_they_travel() {
        let (root, app) = monorepo();
        let vendored = [entry("node_modules/left-pad/index.js")];
        assert!(stays_here("default", &words("node a.js"), &app, &vendored).is_none());
        std::fs::remove_dir_all(root.path().join("node_modules")).unwrap();
        assert!(stays_here("default", &words("node a.js"), &app, &[]).is_none());
        // A folder above the repository does not count.
        let inner = app.join("other");
        std::fs::create_dir_all(inner.join(".git")).unwrap();
        std::fs::create_dir_all(app.join("node_modules")).unwrap();
        assert!(stays_here("default", &words("node a.js"), &inner, &[]).is_none());
    }

    #[test]
    fn installing_packages_stays_even_without_any_yet() {
        let dir = tempfile::tempdir().unwrap();
        let why = |c: &str| stays_here("default", &words(c), dir.path(), &[]);
        for command in [
            "pnpm install --frozen-lockfile",
            "npm ci",
            "yarn",
            "bun add x",
        ] {
            assert!(why(command).unwrap().contains("installs packages"));
        }
        assert!(why("npm run update").is_none());
    }

    #[test]
    fn paths_that_only_exist_here_keep_the_command() {
        let (root, app) = monorepo();
        let elsewhere = tempfile::tempdir().unwrap();
        let script = elsewhere.path().join("job.py");
        std::fs::write(&script, "").unwrap();
        std::fs::write(root.path().join("shared.toml"), "").unwrap();
        let why = |c: String| stays_here("default", &words(&c), &app, &[]);

        assert!(why(format!("python3 {}", script.display())).is_some());
        assert!(why(format!("cargo test --config={}", script.display())).is_some());
        assert!(why("cargo test --config ../shared.toml".to_string()).is_some());
        assert!(why(format!("{} --fast", script.display())).is_some());

        assert!(why("cargo test --config ../missing.toml".to_string()).is_none());
        assert!(why("python3 src/../src".to_string()).is_none());
        assert!(why("/usr/bin/env python3 -m unittest".to_string()).is_none());
        assert!(why("tool --out /nowhere/report.json /tmp".to_string()).is_none());
    }
}
