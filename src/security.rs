use std::path::{Component, Path, PathBuf};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum SecurityError {
    #[error("path must be absolute: {0}")]
    NotAbsolute(PathBuf),
    #[error("path contains disallowed traversal component: {0}")]
    PathTraversal(PathBuf),
    #[error("path does not exist or cannot be inspected: {0}")]
    Unreadable(String),
    #[error("path or ancestor is a symbolic link: {0}")]
    SymlinkNotAllowed(PathBuf),
    #[error("path is not a directory: {0}")]
    NotADirectory(PathBuf),
    #[error("path {path} is owned by uid {actual_uid}, expected uid {expected_uid}")]
    OwnershipMismatch {
        path: PathBuf,
        actual_uid: u32,
        expected_uid: u32,
    },
}

/// Hash a bearer token using BLAKE3 formatted as `blake3:<hex>`.
pub fn hash_token(token: &str) -> String {
    format!("blake3:{}", blake3::hash(token.as_bytes()).to_hex())
}

/// Verify a plaintext bearer token against a stored `blake3:<hex>` (or raw hex) hash in constant time.
pub fn verify_token(token: &str, expected_hash: &str) -> bool {
    let actual = blake3::hash(token.as_bytes()).to_hex();
    let expected = expected_hash
        .strip_prefix("blake3:")
        .unwrap_or(expected_hash);
    constant_time_eq(actual.as_bytes(), expected.as_bytes())
}

/// Constant-time byte slice equality.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Validate that a relative sync path is clean (no root, no prefix, no `..`).
pub fn validate_relative_path(rel: &str) -> Result<PathBuf, SecurityError> {
    let p = Path::new(rel);
    if p.is_absolute() {
        return Err(SecurityError::PathTraversal(p.to_path_buf()));
    }
    let mut clean = PathBuf::new();
    for comp in p.components() {
        match comp {
            Component::Normal(seg) => clean.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(SecurityError::PathTraversal(p.to_path_buf()));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(SecurityError::PathTraversal(p.to_path_buf()));
    }
    Ok(clean)
}

/// Validate that `dir` is an absolute path without `..` components.
pub fn validate_clean_abs_dir(dir: &Path) -> Result<(), SecurityError> {
    if !dir.is_absolute() {
        return Err(SecurityError::NotAbsolute(dir.to_path_buf()));
    }
    for comp in dir.components() {
        if matches!(comp, Component::ParentDir) {
            return Err(SecurityError::PathTraversal(dir.to_path_buf()));
        }
    }
    Ok(())
}

/// Check that `dir` is a real directory (not a symlink, and with no symlink on the target
/// or non-root symlinked path segments under user control) owned by `expected_uid`, without
/// following symlinks (`lstat`).
#[cfg(unix)]
pub fn verify_dir_ownership(dir: &Path, expected_uid: u32) -> Result<(), SecurityError> {
    use std::os::unix::fs::MetadataExt;

    validate_clean_abs_dir(dir)?;

    // Inspect the target directory itself with lstat (does not follow symlinks).
    let meta = std::fs::symlink_metadata(dir)
        .map_err(|e| SecurityError::Unreadable(format!("{}: {}", dir.display(), e)))?;
    if meta.file_type().is_symlink() {
        return Err(SecurityError::SymlinkNotAllowed(dir.to_path_buf()));
    }
    if !meta.file_type().is_dir() {
        return Err(SecurityError::NotADirectory(dir.to_path_buf()));
    }
    let actual_uid = meta.uid();
    if actual_uid != expected_uid {
        return Err(SecurityError::OwnershipMismatch {
            path: dir.to_path_buf(),
            actual_uid,
            expected_uid,
        });
    }

    // Walk prefix components: reject symlinks pointing to directories not owned by
    // `expected_uid` or root (uid 0), while allowing a user's own symlinked workspace root
    // (for example `/home/u/work -> /mnt/data/u/work`) and OS root symlinks (`/var -> /private/var`).
    // Note: the final directory `dir` itself was already rejected if it is a symlink above.
    let mut prefix = PathBuf::new();
    let total_components = dir.components().count();
    for (idx, comp) in dir.components().enumerate() {
        prefix.push(comp);
        if prefix == Path::new("/") || idx + 1 == total_components {
            continue;
        }
        let pmeta = std::fs::symlink_metadata(&prefix)
            .map_err(|e| SecurityError::Unreadable(format!("{}: {}", prefix.display(), e)))?;
        if pmeta.file_type().is_symlink() {
            let link_uid = pmeta.uid();
            if link_uid != 0 && link_uid != expected_uid {
                return Err(SecurityError::SymlinkNotAllowed(prefix));
            }
            let target_meta = std::fs::metadata(&prefix)
                .map_err(|e| SecurityError::Unreadable(format!("{}: {}", prefix.display(), e)))?;
            let target_uid = target_meta.uid();
            if target_uid != 0 && target_uid != expected_uid {
                return Err(SecurityError::OwnershipMismatch {
                    path: prefix,
                    actual_uid: target_uid,
                    expected_uid,
                });
            }
        }
    }

    Ok(())
}

/// Return the effective UID of the current process on Unix.
#[cfg(unix)]
pub fn current_uid() -> u32 {
    // SAFETY: geteuid has no preconditions and always succeeds.
    unsafe { libc::geteuid() }
}

/// Generate a cryptographically random hex token (32 bytes = 64 hex chars).
pub fn generate_random_token() -> String {
    // Combine two UUID v4 values (256 bits of CSPRNG randomness) and hash with BLAKE3.
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    blake3::hash(&bytes).to_hex().to_string()
}

/// Create `dir` and its parents (mode 0700), or check the one there: it must be a
/// directory, not a link, owned by this user. One whose mode gives others any access is
/// set to 0700, and the answer is `true`. An error says why `dir` cannot be used.
#[cfg(unix)]
pub fn private_dir(dir: &Path) -> Result<bool, String> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .map_err(|e| format!("cannot create it ({e})"))?;
    let meta = std::fs::symlink_metadata(dir).map_err(|e| format!("cannot read it ({e})"))?;
    if !meta.file_type().is_dir() {
        return Err("it is not a directory".to_string());
    }
    let uid = current_uid();
    if meta.uid() != uid {
        return Err(format!(
            "it belongs to uid {}, not to you (uid {uid})",
            meta.uid()
        ));
    }
    if meta.mode() & 0o077 == 0 {
        return Ok(false);
    }
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
        .map_err(|e| format!("it cannot be made private ({e})"))?;
    Ok(true)
}

#[cfg(not(unix))]
pub fn private_dir(dir: &Path) -> Result<bool, String> {
    std::fs::create_dir_all(dir).map_err(|e| format!("cannot create it ({e})"))?;
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_hashing_and_verification() {
        let secret = "super-secret-tenant-token";
        let hashed = hash_token(secret);
        assert!(hashed.starts_with("blake3:"));
        assert_ne!(hashed, secret);
        assert!(verify_token(secret, &hashed));
        assert!(!verify_token("wrong-token", &hashed));
        assert!(!verify_token(secret, "blake3:0000"));
    }

    #[test]
    fn relative_path_validation_blocks_traversal() {
        assert!(validate_relative_path("src/main.rs").is_ok());
        assert!(validate_relative_path("./src/main.rs").is_ok());
        assert!(validate_relative_path("../etc/passwd").is_err());
        assert!(validate_relative_path("a/../../b").is_err());
        assert!(validate_relative_path("/etc/passwd").is_err());
        assert!(validate_relative_path("").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn dir_ownership_checks_uid_and_rejects_symlinks() {
        let tmp = tempfile::tempdir().unwrap();
        let uid = current_uid();

        // Real directory owned by current user succeeds.
        verify_dir_ownership(tmp.path(), uid).unwrap();

        // Wrong UID fails.
        let err = verify_dir_ownership(tmp.path(), uid.wrapping_add(1)).unwrap_err();
        assert!(matches!(err, SecurityError::OwnershipMismatch { .. }));

        // Symlink to directory fails without following link.
        let real_sub = tmp.path().join("real");
        std::fs::create_dir(&real_sub).unwrap();
        let link_sub = tmp.path().join("link");
        std::os::unix::fs::symlink(&real_sub, &link_sub).unwrap();
        let err = verify_dir_ownership(&link_sub, uid).unwrap_err();
        assert!(matches!(err, SecurityError::SymlinkNotAllowed(_)));

        // Real dir inside a user-owned symlink ancestor pointing to user-owned target succeeds.
        let nested = real_sub.join("nested");
        std::fs::create_dir(&nested).unwrap();
        let through_link = link_sub.join("nested");
        verify_dir_ownership(&through_link, uid).unwrap();

        // Non-directory fails.
        let file = tmp.path().join("file.txt");
        std::fs::write(&file, "hi").unwrap();
        let err = verify_dir_ownership(&file, uid).unwrap_err();
        assert!(matches!(err, SecurityError::NotADirectory(_)));
    }

    /// A private directory is created with mode 0700, one that gives others any access is
    /// set to 0700, and one that is a link or not this user's is refused.
    #[cfg(unix)]
    #[test]
    fn private_directories_are_this_users_and_mode_0700() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("state/turns");
        assert_eq!(private_dir(&dir), Ok(false));
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o700);
        for wide in [0o755, 0o777] {
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(wide)).unwrap();
            assert_eq!(private_dir(&dir), Ok(true));
            assert_eq!(mode(&dir), 0o700);
        }
        if current_uid() != 0 {
            let refused = private_dir(Path::new("/")).unwrap_err();
            assert!(refused.contains("belongs to uid 0"), "{refused}");
        }
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        assert_eq!(private_dir(&link), Err("it is not a directory".to_string()));
    }
}
