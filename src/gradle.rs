/// Return the Gradle init script (`relevo.gradle`) embedded in the binary.
pub fn init_script() -> &'static str {
    include_str!("../assets/relevo.gradle")
}

/// Return the optional lightweight shell wrapper for `gradlew` that skips local Gradle
/// JVM startup before delegating to `relevo run`.
pub fn gradlew_wrapper_script() -> &'static str {
    include_str!("../assets/gradlew-wrapper.sh")
}
