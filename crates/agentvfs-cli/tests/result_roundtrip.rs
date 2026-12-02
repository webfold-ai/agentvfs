//! Linux integration check for the public, authenticated sidecar protocol.
#![cfg(all(target_os = "linux", feature = "disk"))]

#[test]
fn tool_result_reopens_after_restart_and_stays_workspace_scoped() -> std::io::Result<()> {
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/result_roundtrip.py");
    let status = std::process::Command::new("python3")
        .arg(script)
        .arg(env!("CARGO_BIN_EXE_agentvfs"))
        .status()?;
    assert!(status.success(), "result roundtrip failed with {status}");
    Ok(())
}
