fn main() {
    println!("cargo:rerun-if-env-changed=TELEMETRY_BUILD_SOURCE_REVISION");
    if let Some(revision) = std::env::var("TELEMETRY_BUILD_SOURCE_REVISION")
        .ok()
        .filter(|value| !value.is_empty())
    {
        assert!(
            matches!(revision.len(), 40 | 64)
                && revision.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "TELEMETRY_BUILD_SOURCE_REVISION must be a full Git object ID"
        );
        println!("cargo:rustc-env=TELEMETRY_LINKED_SOURCE_REVISION={revision}");
    }
}
