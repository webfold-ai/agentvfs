#![cfg(feature = "local_sessions")]
//! Real CLI mount parsing, read-only enforcement and explicit-root isolation.
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);
fn root() -> std::io::Result<PathBuf> {
    let p = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "local sessions {} {}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&p)?;
    Ok(p)
}
fn cli(spec: &str, command: &str) -> std::io::Result<Output> {
    Command::new(env!("CARGO_BIN_EXE_agentvfs"))
        .args(["--mount", spec, "run", command])
        .output()
}
#[test]
fn explicit_claude_root_reads_and_refuses_writes() -> std::io::Result<()> {
    let root = root()?;
    let file = root.join("fixture.jsonl");
    let raw = "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"fixture café\"}}\n";
    std::fs::write(&file, raw)?;
    let spec = format!("/memory/claude=claude:{}", root.display());
    let out = cli(&spec, "cat /memory/claude/sessions/fixture/messages.jsonl")?;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("fixture café"));
    let out = cli(
        &spec,
        "echo replaced > /memory/claude/sessions/fixture/raw.jsonl",
    )?;
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("read-only"));
    assert_eq!(std::fs::read_to_string(file)?, raw);
    Ok(())
}
#[test]
fn explicit_codex_root_reads_messages() -> std::io::Result<()> {
    let root = root()?;
    std::fs::write(root.join("rollout-fixture.jsonl"),
        "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"type\":\"input_text\",\"text\":\"codex fixture\"}]}}\n"
    )?;
    let out = cli(
        &format!("/memory/codex=codex:{}", root.display()),
        "cat /memory/codex/sessions/rollout-fixture/messages.jsonl",
    )?;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("codex fixture"));
    Ok(())
}
#[test]
fn empty_explicit_root_does_not_fall_back_to_home() -> std::io::Result<()> {
    let out = cli("/memory/claude=claude:", "ls /memory/claude/sessions")?;
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("unknown mount spec"));
    Ok(())
}
