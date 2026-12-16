---
name: relevo-gradle-init
description: >-
  Maintain assets/relevo.gradle and tests/gradle_integration.rs for Gradle 7, 8,
  and 9 with --configuration-cache and isolated projects enabled.
---

# relevo Gradle init script guide

## Key files

- `assets/relevo.gradle`: embedded into the binary via `src/gradle.rs` and printed by `relevo gradle-init`.
- `tests/gradle_integration.rs`: end-to-end test suite against Gradle 8.14.2 and Gradle 9.0.0 with `--configuration-cache`.
- `tests/fixtures/gradle-sample/`: minimal Gradle wrapper project used by `gradle_integration`.
- `docs/design.md`: documents the mechanism and configuration cache behavior.

## Hard rules for `assets/relevo.gradle`

1. **Scope and recursion guard:** in a root build, clear the `relevo.turn` system property first, then return immediately if `gradle.parent != null`, `RELEVO_ACTIVE == '1'`, or `RELEVO_DISABLE == '1'`.
2. **Never mutate projects:** keep the script compatible with isolated projects and configuration cache. The one task setting is `RELEVO_ACTIVE=1` on `Exec` tasks of a local build and of its included builds and `buildSrc`, applied lazily with `withType(Exec).configureEach` through `gradle.lifecycle.beforeProject` (falling back to `gradle.allprojects` before Gradle 8.8), so a build such a task starts runs under this build's memory turn even when its `gradlew` connects to an idle daemon that the process walk of `relevo place` cannot trace back to this build (AGENTS.md rule 6).
3. **`relevo.turn` is a contract with other init scripts:** set it to `held` (admission `admitted` or `inherited`) or `remote` inside `ValueSource.obtain()`, which clears it first, because on a configuration cache hit only `obtain()` runs. Leave it unset when relevo steps aside or holds no turn. See `docs/design.md`, Gradle client.
4. **External process at configuration time:** always wrap `relevo place --kind gradle --dir <root> --prepare --json -- <args>` inside `ValueSource` (`ProviderFactory.of(...)`). Calling `ProcessBuilder.start()` directly in `init.d` fails Gradle 8 and 9 configuration cache.
5. **Verify and upload BEFORE touching `StartParameter`:** `--prepare` checks the worker's `/health` endpoint and completes the Up sync. If anything fails, `relevo place` returns local fallback and `StartParameter` remains untouched.
6. **Gradle 9 compatible redirection:** never call `setSettingsFile` or `setBuildFile` (removed in Gradle 9) and never inspect `StartParameter.getProperties()` (triggers deprecation warnings). Redirect remote runs using a stub directory at a stable path per build root and arguments, whose build files are only rewritten when their content changes, with `setCurrentDir(stubDir)`, `setProjectDir(stubDir)`, `setTaskNames(['relevoRemoteRun'])`, and `setExcludedTaskNames([])`. Read `--configuration-cache` via `BuildFeatures`.
7. **Live output through the Gradle daemon:** inside `RelevoRemoteRunTask`, pump `proc.inputStream` to `System.out` and `proc.errorStream` to `System.err`. Do NOT use `ProcessBuilder.inheritIO()`, because a Gradle daemon's OS stdout/stderr is not forwarded to the Gradle CLI client.
8. **Configuration cache hits and local leases:**
   - Return constant `"local"` from `ValueSource.obtain()` for local builds so CC entries reuse cleanly (`Reusing configuration cache`).
   - Return `"remote:<worker>"` for remote builds, never the ticket: a cached local entry still invalidates when a remote worker becomes available, and repeated remote builds on the same worker reuse the stub build's entry. The `ValueSource` writes the ticket into the job spec of the stable stub directory instead.
   - Keep ephemeral ticket IDs and renewal schedulers in an in-memory static holder (`RelevoEphemeralState`), never in `BuildServiceParameters`.
   - Use `BuildService<BuildServiceParameters.None>` implementing `OperationCompletionListener` and `AutoCloseable` registered via `BuildEventsListenerRegistry.onTaskCompletion`.

## Verification

Always test against both Gradle 8 and Gradle 9 with `--configuration-cache` and `--warning-mode all` when editing `assets/relevo.gradle`:

```sh
cargo test --test gradle_integration -- --nocapture
```
