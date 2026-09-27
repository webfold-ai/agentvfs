//! Integration tests for `ClaudeResource`/`CodexResource` (the `mem` feature's `local_sessions`
//! sub-feature) — mounted into a real [`Workspace`] and driven through its public API, the same
//! way `agentvfs-cli` or an agent's shell session would touch them. Complements the inline
//! `#[cfg(test)]` unit tests in `resources/local_sessions.rs` (which exercise the resource types
//! directly); these instead prove the Workspace mount/dispatch path and the record shapes found
//! in this machine's real `~/.claude/projects` and `~/.codex/sessions` trees.
#![cfg(feature = "local_sessions")]
// Integration tests are their own crate, so `lib.rs`'s `cfg_attr(test, allow(...))` doesn't reach
// here — same rationale: `.expect(...)` for setup is fine in test code.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use agentvfs::resources::{ClaudeResource, CodexResource};
use agentvfs::{Caller, Resource, VPath, Workspace};
use bytes::Bytes;
use std::sync::Arc;

fn nonce() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos()
}

/// Mounted at `/claude`, listing and reading a Claude Code session go through the Workspace's
/// longest-prefix dispatch exactly as `cat`/`ls` in the shell interpreter would call them.
#[tokio::test]
async fn claude_resource_mounts_and_serves_parsed_views() {
    let root = std::env::temp_dir().join(format!("agentvfs-it-claude-{}", nonce()));
    let dir = root.join("-home-ctown-projects-demo");
    std::fs::create_dir_all(&dir).expect("mkdir");
    std::fs::write(
        dir.join("session-one.jsonl"),
        concat!(
            "{\"type\":\"user\",\"uuid\":\"u1\",\"timestamp\":\"t0\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n",
            "{\"type\":\"assistant\",\"uuid\":\"a1\",\"timestamp\":\"t1\",\"message\":{\"role\":\"assistant\",\"content\":[",
            "{\"type\":\"thinking\",\"thinking\":\"let me check\"},",
            "{\"type\":\"text\",\"text\":\"done\"},",
            "{\"type\":\"tool_use\",\"id\":\"t1\",\"name\":\"Read\",\"input\":{\"file_path\":\"x\"}}]}}\n",
            // A record type Claude Code actually emits alongside chat turns (session bookkeeping) —
            // must be silently skipped, not mistaken for a message/tool_use/thinking record.
            "{\"type\":\"ai-title\",\"title\":\"demo session\"}\n",
        ),
    )
    .expect("write session");

    let ws = Workspace::new().mount(
        "/claude",
        Arc::new(ClaudeResource::from_root(&root)) as Arc<dyn Resource>,
    );

    let mut names: Vec<String> = ws
        .list(&VPath::new(
            "/claude/sessions/-home-ctown-projects-demo/session-one",
        ))
        .await
        .expect("list session dir")
        .into_iter()
        .map(|e| e.name)
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            "messages.jsonl".to_owned(),
            "raw.jsonl".to_owned(),
            "thinking.jsonl".to_owned(),
            "tool_use.jsonl".to_owned(),
        ]
    );

    let messages = ws
        .read(&VPath::new(
            "/claude/sessions/-home-ctown-projects-demo/session-one/messages.jsonl",
        ))
        .await
        .expect("read messages");
    let text = String::from_utf8(messages.to_vec()).expect("utf8");
    assert_eq!(
        text.lines().count(),
        2,
        "user + assistant, ai-title dropped"
    );
    assert!(text.contains("\"role\":\"assistant\""));
    assert!(text.contains("done"));

    // Read-only: the mount must refuse writes even though the caller has no restrictions applied
    // at the Workspace layer — the resource itself is the enforcement point.
    let write_err = ws
        .write(
            &VPath::new("/claude/sessions/-home-ctown-projects-demo/session-one/messages.jsonl"),
            Bytes::from_static(b"tampered"),
        )
        .await;
    assert!(write_err.is_err());

    std::fs::remove_dir_all(&root).ok();
}

/// Codex rollouts carry two distinct assistant-turn shapes on this machine: plain
/// `{"type":"message","role":"assistant",…}` from ordinary sessions, and
/// `{"type":"agent_message","author":…,…}` from Orca-dispatched sub-agent turns (no `role`
/// field). Both must surface in `messages.jsonl`.
#[tokio::test]
async fn codex_resource_surfaces_agent_message_alongside_plain_message() {
    let root = std::env::temp_dir().join(format!("agentvfs-it-codex-{}", nonce()));
    let dir = root.join("2026/09/27");
    std::fs::create_dir_all(&dir).expect("mkdir");
    std::fs::write(
        dir.join("rollout-demo.jsonl"),
        concat!(
            "{\"type\":\"response_item\",\"timestamp\":\"t0\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"plain reply\"}]}}\n",
            "{\"type\":\"response_item\",\"timestamp\":\"t1\",\"payload\":{\"type\":\"agent_message\",\"author\":\"/root\",\"recipient\":\"/root/worker\",\"content\":[{\"type\":\"input_text\",\"text\":\"dispatch reply\"}]}}\n",
        ),
    )
    .expect("write rollout");

    let ws = Workspace::new().mount(
        "/codex",
        Arc::new(CodexResource::from_root(&root)) as Arc<dyn Resource>,
    );

    let messages = ws
        .read(&VPath::new(
            "/codex/sessions/2026/09/27/rollout-demo/messages.jsonl",
        ))
        .await
        .expect("read messages");
    let text = String::from_utf8(messages.to_vec()).expect("utf8");
    assert_eq!(text.lines().count(), 2);
    assert!(text.contains("plain reply"));
    assert!(text.contains("dispatch reply"));
    assert!(
        text.contains("\"role\":\"/root\""),
        "agent_message role falls back to author: {text}"
    );

    std::fs::remove_dir_all(&root).ok();
}

/// Real `~/.codex/sessions` `reasoning` records overwhelmingly carry only `encrypted_content`
/// (the Responses API's opaque reasoning token) — empty `summary`, no `content`. Those must be
/// dropped rather than flooding `thinking.jsonl` with `{"summary":[],"content":null}` noise; a
/// record with a real visible summary must still come through.
#[tokio::test]
async fn codex_resource_drops_encrypted_only_reasoning_but_keeps_visible_summaries() {
    let root = std::env::temp_dir().join(format!("agentvfs-it-codex-reasoning-{}", nonce()));
    let dir = root.join("2026/09/27");
    std::fs::create_dir_all(&dir).expect("mkdir");
    std::fs::write(
        dir.join("rollout-demo.jsonl"),
        concat!(
            "{\"type\":\"response_item\",\"timestamp\":\"t0\",\"payload\":{\"type\":\"reasoning\",\"summary\":[],\"encrypted_content\":\"opaque\"}}\n",
            "{\"type\":\"response_item\",\"timestamp\":\"t1\",\"payload\":{\"type\":\"reasoning\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"visible plan\"}]}}\n",
        ),
    )
    .expect("write rollout");

    let ws = Workspace::new().mount(
        "/codex",
        Arc::new(CodexResource::from_root(&root)) as Arc<dyn Resource>,
    );

    let thinking = ws
        .read(&VPath::new(
            "/codex/sessions/2026/09/27/rollout-demo/thinking.jsonl",
        ))
        .await
        .expect("read thinking");
    let text = String::from_utf8(thinking.to_vec()).expect("utf8");
    assert_eq!(
        text.lines().count(),
        1,
        "only the visible-summary record survives: {text}"
    );
    assert!(text.contains("visible plan"));

    std::fs::remove_dir_all(&root).ok();
}

/// The Caller is threaded through but ignored (read-only local disk, no tenant scoping) — proves
/// the mount works with a non-default Caller too, matching how the dispatcher calls every
/// resource in production.
#[tokio::test]
async fn claude_resource_ignores_caller_identity() {
    let root = std::env::temp_dir().join(format!("agentvfs-it-claude-caller-{}", nonce()));
    let dir = root.join("proj");
    std::fs::create_dir_all(&dir).expect("mkdir");
    std::fs::write(
        dir.join("s.jsonl"),
        "{\"type\":\"user\",\"uuid\":\"u1\",\"timestamp\":\"t0\",\"message\":{\"role\":\"user\",\"content\":\"hello\"}}\n",
    )
    .expect("write");

    let resource = ClaudeResource::from_root(&root);
    let caller = Caller {
        subject: Some("someone".into()),
        token: Some("shouldnt-matter".into()),
        tenant: Some("tenant-a".into()),
    };
    let bytes = resource
        .read(&VPath::new("/sessions/proj/s/messages.jsonl"), &caller)
        .await
        .expect("read with caller");
    assert!(String::from_utf8(bytes.to_vec())
        .expect("utf8")
        .contains("hello"));

    std::fs::remove_dir_all(&root).ok();
}
