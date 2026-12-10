/// Return the Gradle init script (`relevo.gradle`) embedded in the binary.
pub fn init_script() -> &'static str {
    include_str!("../assets/relevo.gradle")
}
