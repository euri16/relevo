//! Regression tests for the findings of the second review.

use std::fs;

/// A file left (by a killed client) or planted (by another user in a shared allowed
/// root) under a name a fetch could pick for its temporary file never fails the fetch.
#[test]
fn taken_temp_names_never_fail_a_fetch() {
    let src = tempfile::tempdir().unwrap();
    fs::create_dir_all(src.path().join("build/outputs")).unwrap();
    fs::write(src.path().join("build/outputs/app.apk"), b"new apk").unwrap();
    let archive =
        relevo::sync::pack_zstd_tar(src.path(), &["build/outputs/app.apk".to_string()]).unwrap();

    let dest = tempfile::tempdir().unwrap();
    let out = dest.path().join("build/outputs");
    fs::create_dir_all(&out).unwrap();
    let pid = std::process::id();
    for n in 0..2000u64 {
        fs::write(out.join(format!(".relevo-part-{pid}-{n}")), b"").unwrap();
    }
    let res = relevo::sync::unpack_zstd_tar_reader(dest.path(), archive.as_slice());
    assert!(
        res.is_ok(),
        "fetch failed because a temp name was taken: {:#}",
        res.unwrap_err()
    );
}
