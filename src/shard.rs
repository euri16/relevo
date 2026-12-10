use std::fs;
use std::path::Path;

use ignore::WalkBuilder;

/// Strategy for splitting a test command into parallel shards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardBy {
    Auto,
    Module,
    Class,
}

/// One discovered test shard ready to be placed and executed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestShardPlan {
    pub shard_id: String,
    pub tasks: Vec<String>,
    pub command: Vec<String>,
    pub extra_env: Vec<(String, String)>,
}

/// Aggregated JUnit XML counts across fetched test results.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JunitSummary {
    pub files: usize,
    pub tests: u64,
    pub failures: u64,
    pub errors: u64,
    pub skipped: u64,
}

/// Discover Gradle subproject modules that contain a `src/test` directory by parsing
/// `include(...)` declarations in `settings.gradle` or `settings.gradle.kts`.
pub fn discover_gradle_test_modules(root: &Path) -> Vec<String> {
    let settings = [
        root.join("settings.gradle"),
        root.join("settings.gradle.kts"),
    ]
    .into_iter()
    .find(|p| p.exists());
    let Some(settings_path) = settings else {
        return Vec::new();
    };
    let Ok(raw) = fs::read_to_string(&settings_path) else {
        return Vec::new();
    };

    let mut modules = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("//") || !trimmed.contains("include") {
            continue;
        }
        // Extract quoted string literals on lines containing `include`.
        let mut chars = trimmed.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\'' || c == '"' {
                let quote = c;
                let mut lit = String::new();
                for inner in chars.by_ref() {
                    if inner == quote {
                        break;
                    }
                    lit.push(inner);
                }
                let cleaned = lit.trim();
                if cleaned.is_empty() {
                    continue;
                }
                let colon_name = if cleaned.starts_with(':') {
                    cleaned.to_string()
                } else {
                    format!(":{cleaned}")
                };
                let rel_dir = colon_name.trim_start_matches(':').replace(':', "/");
                if root.join(&rel_dir).join("src/test").is_dir() && !modules.contains(&colon_name) {
                    modules.push(colon_name);
                }
            }
        }
    }
    modules.sort();
    modules
}

/// Discover Kotlin/Java test class FQDNs under `**/src/test/**`.
pub fn discover_jvm_test_classes(root: &Path) -> Vec<String> {
    let mut classes = Vec::new();
    let mut walker = WalkBuilder::new(root);
    walker
        .hidden(false)
        .follow_links(false)
        .git_ignore(true)
        .parents(false);

    for dent in walker.build().flatten() {
        let path = dent.path();
        if !path.is_file() {
            continue;
        }
        let path_str = path.to_string_lossy();
        if !path_str.contains("/src/test/") && !path_str.contains("\\src\\test\\") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some(ext) = path.extension().and_then(|s| s.to_str()) else {
            continue;
        };
        if !matches!(ext, "kt" | "java") {
            continue;
        }
        if !stem.ends_with("Test") && !stem.ends_with("Tests") {
            continue;
        }
        let pkg = fs::read_to_string(path)
            .ok()
            .and_then(|src| extract_package_name(&src));
        let fqcn = match pkg {
            Some(p) if !p.is_empty() => format!("{p}.{stem}"),
            _ => stem.to_string(),
        };
        if !classes.contains(&fqcn) {
            classes.push(fqcn);
        }
    }
    classes.sort();
    classes
}

fn extract_package_name(source: &str) -> Option<String> {
    for line in source.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("package ") {
            let pkg = rest.trim().trim_end_matches(';').trim();
            if !pkg.is_empty() {
                return Some(pkg.to_string());
            }
        }
    }
    None
}

/// Build shard execution plans for `relevo test`.
pub fn plan_test_shards(
    kind: &str,
    dir: &Path,
    command: &[String],
    requested_shards: usize,
    by: ShardBy,
) -> Vec<TestShardPlan> {
    let n = requested_shards.max(1);
    if n == 1 {
        return vec![TestShardPlan {
            shard_id: "shard-1".to_string(),
            tasks: command.to_vec(),
            command: command.to_vec(),
            extra_env: vec![
                ("RELEVO_SHARD_INDEX".to_string(), "0".to_string()),
                ("RELEVO_SHARD_TOTAL".to_string(), "1".to_string()),
            ],
        }];
    }

    if kind == "gradle" {
        let use_modules = match by {
            ShardBy::Module => true,
            ShardBy::Class => false,
            ShardBy::Auto => discover_gradle_test_modules(dir).len() >= 2,
        };

        if use_modules {
            let modules = discover_gradle_test_modules(dir);
            if modules.len() >= 2 {
                return build_gradle_module_shards(command, &modules, n);
            }
        }

        let classes = discover_jvm_test_classes(dir);
        if classes.len() >= 2 {
            return build_gradle_class_shards(command, &classes, n);
        }
    }

    // Generic fallback: run N shards with RELEVO_SHARD_INDEX (0..N-1) and RELEVO_SHARD_TOTAL.
    (0..n)
        .map(|i| TestShardPlan {
            shard_id: format!("shard-{}", i + 1),
            tasks: vec![format!("shard-{}", i + 1)],
            command: command.to_vec(),
            extra_env: vec![
                ("RELEVO_SHARD_INDEX".to_string(), i.to_string()),
                ("RELEVO_SHARD_TOTAL".to_string(), n.to_string()),
            ],
        })
        .collect()
}

fn build_gradle_module_shards(
    base_cmd: &[String],
    modules: &[String],
    max_shards: usize,
) -> Vec<TestShardPlan> {
    let exe = base_cmd
        .first()
        .cloned()
        .unwrap_or_else(|| "./gradlew".to_string());
    // Detect base task name (default `test`) and preserve flags.
    let mut base_task = "test".to_string();
    let mut flags = Vec::new();
    for arg in base_cmd.iter().skip(1) {
        if arg.starts_with('-') {
            flags.push(arg.clone());
        } else if base_task == "test" {
            base_task = arg.rsplit(':').next().unwrap_or(arg).to_string();
        }
    }

    let bucket_count = max_shards.min(modules.len());
    let mut buckets: Vec<Vec<String>> = vec![Vec::new(); bucket_count];
    for (idx, m) in modules.iter().enumerate() {
        buckets[idx % bucket_count].push(format!("{m}:{base_task}"));
    }

    buckets
        .into_iter()
        .enumerate()
        .map(|(i, tasks)| {
            let mut cmd = vec![exe.clone()];
            cmd.extend(tasks.iter().cloned());
            cmd.extend(flags.iter().cloned());
            TestShardPlan {
                shard_id: format!("shard-{}", i + 1),
                tasks,
                command: cmd,
                extra_env: vec![
                    ("RELEVO_SHARD_INDEX".to_string(), i.to_string()),
                    ("RELEVO_SHARD_TOTAL".to_string(), bucket_count.to_string()),
                ],
            }
        })
        .collect()
}

fn build_gradle_class_shards(
    base_cmd: &[String],
    classes: &[String],
    max_shards: usize,
) -> Vec<TestShardPlan> {
    let bucket_count = max_shards.min(classes.len());
    let mut buckets: Vec<Vec<String>> = vec![Vec::new(); bucket_count];
    for (idx, cls) in classes.iter().enumerate() {
        buckets[idx % bucket_count].push(cls.clone());
    }

    buckets
        .into_iter()
        .enumerate()
        .map(|(i, cls_list)| {
            let mut cmd = base_cmd.to_vec();
            for cls in &cls_list {
                cmd.push("--tests".to_string());
                cmd.push(cls.clone());
            }
            TestShardPlan {
                shard_id: format!("shard-{}", i + 1),
                tasks: cls_list,
                command: cmd,
                extra_env: vec![
                    ("RELEVO_SHARD_INDEX".to_string(), i.to_string()),
                    ("RELEVO_SHARD_TOTAL".to_string(), bucket_count.to_string()),
                ],
            }
        })
        .collect()
}

/// Scan `root` for JUnit XML reports (`TEST-*.xml`) and aggregate totals.
pub fn summarize_junit_xml(root: &Path) -> JunitSummary {
    let mut summary = JunitSummary::default();
    let mut walker = WalkBuilder::new(root);
    walker
        .hidden(false)
        .follow_links(false)
        .git_ignore(false)
        .parents(false);

    for dent in walker.build().flatten() {
        let path = dent.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !(name.starts_with("TEST-") && name.ends_with(".xml")) {
            continue;
        }
        if let Ok(xml) = fs::read_to_string(path)
            && let Some((t, f, e, s)) = parse_testsuite_attrs(&xml)
        {
            summary.files += 1;
            summary.tests += t;
            summary.failures += f;
            summary.errors += e;
            summary.skipped += s;
        }
    }
    summary
}

fn parse_testsuite_attrs(xml: &str) -> Option<(u64, u64, u64, u64)> {
    let start = xml.find("<testsuite")?;
    let rest = &xml[start..];
    let end = rest.find('>')?;
    let tag = &rest[..end];
    let tests = extract_xml_u64(tag, "tests")?;
    let failures = extract_xml_u64(tag, "failures").unwrap_or(0);
    let errors = extract_xml_u64(tag, "errors").unwrap_or(0);
    let skipped = extract_xml_u64(tag, "skipped").unwrap_or(0);
    Some((tests, failures, errors, skipped))
}

fn extract_xml_u64(tag: &str, attr: &str) -> Option<u64> {
    let needle = format!("{attr}=\"");
    let pos = tag.find(&needle)?;
    let rest = &tag[pos + needle.len()..];
    let end = rest.find('"')?;
    rest[..end].parse::<u64>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovers_gradle_modules_and_jvm_classes_and_builds_shards() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(
            tmp.path().join("settings.gradle"),
            "rootProject.name = 'multi'\ninclude(':core', ':data', ':ui')\n",
        )
        .unwrap();
        for m in ["core", "data", "ui"] {
            let test_dir = tmp
                .path()
                .join(format!("{m}/src/test/java/com/example/{m}"));
            fs::create_dir_all(&test_dir).unwrap();
            fs::write(
                test_dir.join(format!("{}Test.java", capitalize(m))),
                format!(
                    "package com.example.{m};\npublic class {}Test {{}}\n",
                    capitalize(m)
                ),
            )
            .unwrap();
        }

        let mods = discover_gradle_test_modules(tmp.path());
        assert_eq!(mods, vec![":core", ":data", ":ui"]);

        let classes = discover_jvm_test_classes(tmp.path());
        assert_eq!(
            classes,
            vec![
                "com.example.core.CoreTest",
                "com.example.data.DataTest",
                "com.example.ui.UiTest"
            ]
        );

        let base = vec![
            "./gradlew".to_string(),
            "test".to_string(),
            "--no-daemon".to_string(),
        ];
        let mod_shards = plan_test_shards("gradle", tmp.path(), &base, 2, ShardBy::Module);
        assert_eq!(mod_shards.len(), 2);
        assert_eq!(mod_shards[0].tasks, vec![":core:test", ":ui:test"]);
        assert_eq!(mod_shards[1].tasks, vec![":data:test"]);

        let cls_shards = plan_test_shards("gradle", tmp.path(), &base, 2, ShardBy::Class);
        assert_eq!(cls_shards.len(), 2);
        assert!(cls_shards[0].command.contains(&"--tests".to_string()));
        assert!(
            cls_shards[0]
                .command
                .contains(&"com.example.core.CoreTest".to_string())
        );
    }

    #[test]
    fn junit_xml_summary_aggregates_all_testsuites() {
        let tmp = tempfile::tempdir().unwrap();
        let res = tmp.path().join("build/test-results/test");
        fs::create_dir_all(&res).unwrap();
        fs::write(
            res.join("TEST-a.xml"),
            r#"<?xml version="1.0"?><testsuite name="A" tests="5" skipped="1" failures="0" errors="0"></testsuite>"#,
        )
        .unwrap();
        fs::write(
            res.join("TEST-b.xml"),
            r#"<?xml version="1.0"?><testsuite name="B" tests="3" skipped="0" failures="1" errors="1"></testsuite>"#,
        )
        .unwrap();

        let sum = summarize_junit_xml(tmp.path());
        assert_eq!(
            sum,
            JunitSummary {
                files: 2,
                tests: 8,
                failures: 1,
                errors: 1,
                skipped: 1,
            }
        );
    }

    fn capitalize(s: &str) -> String {
        let mut c = s.chars();
        match c.next() {
            None => String::new(),
            Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
        }
    }
}
