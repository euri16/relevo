#!/bin/sh
# Optional lightweight wrapper that routes `./gradlew` directly through `relevo run`
# without starting a local Gradle JVM first. Install on PATH ahead of or alongside
# your Gradle workflow, or invoke as `gradlew-relevo <gradle args>`.
set -eu

REAL_GRADLEW="./gradlew"
if [ ! -x "$REAL_GRADLEW" ]; then
    REAL_GRADLEW="gradle"
fi

if [ "${RELEVO_ACTIVE:-0}" = "1" ] || [ "${RELEVO_DISABLE:-0}" = "1" ]; then
    exec "$REAL_GRADLEW" "$@"
fi

RELEVO_BIN="${RELEVO_BIN:-relevo}"
if ! command -v "$RELEVO_BIN" >/dev/null 2>&1; then
    exec "$REAL_GRADLEW" "$@"
fi

exec "$RELEVO_BIN" run --kind gradle -- "$REAL_GRADLEW" "$@"
