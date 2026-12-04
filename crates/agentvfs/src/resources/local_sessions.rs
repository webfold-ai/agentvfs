//! Local, read-only views of Claude Code and Codex rollout JSONL files.
use super::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
use anyhow::Context;
use async_trait::async_trait;
use bytes::Bytes;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

const VIEWS: [&str; 4] = [
    "raw.jsonl",
    "messages.jsonl",
    "tool_use.jsonl",
    "thinking.jsonl",
];

#[derive(Clone, Copy)]
enum Format {
    Claude,
    Codex,
    Pi,
}

struct SessionTree {
    root: PathBuf,
    format: Format,
}

/// Read Claude Code sessions below `~/.claude/projects`.
pub struct ClaudeResource(SessionTree);
/// Read Codex rollouts below `~/.codex/sessions`.
pub struct CodexResource(SessionTree);
/// Read Pi sessions below `~/.pi/agent/sessions`.
pub struct PiResource(SessionTree);

impl ClaudeResource {
    /// Uses the current user's HOME. Mount at `/claude`.
    pub fn new() -> Result<Self> {
        Ok(Self::from_root(home()?.join(".claude/projects")))
    }
    /// Override the session root, useful for tests and nonstandard installations.
    pub fn from_root(root: impl Into<PathBuf>) -> Self {
        Self(SessionTree {
            root: root.into(),
            format: Format::Claude,
        })
    }
}
impl CodexResource {
    /// Uses the current user's HOME. Mount at `/codex`.
    pub fn new() -> Result<Self> {
        Ok(Self::from_root(home()?.join(".codex/sessions")))
    }
    /// Override the session root, useful for tests and nonstandard installations.
    pub fn from_root(root: impl Into<PathBuf>) -> Self {
        Self(SessionTree {
            root: root.into(),
            format: Format::Codex,
        })
    }
}
impl PiResource {
    /// Uses the current user's HOME. Mount at `/pi`.
    pub fn new() -> Result<Self> {
        Ok(Self::from_root(home()?.join(".pi/agent/sessions")))
    }
    /// Override the session root, useful for tests and nonstandard installations.
    pub fn from_root(root: impl Into<PathBuf>) -> Self {
        Self(SessionTree {
            root: root.into(),
            format: Format::Pi,
        })
    }
}
fn home() -> Result<PathBuf> {
    Ok(PathBuf::from(
        std::env::var_os("HOME").context("HOME is not set")?,
    ))
}

impl SessionTree {
    fn session_file(&self, p: &VPath) -> Option<(PathBuf, Option<String>)> {
        let mut parts: Vec<&str> = p
            .as_str()
            .strip_prefix("/sessions/")?
            .split('/')
            .filter(|s| !s.is_empty())
            .collect();
        let view = if VIEWS.contains(parts.last()?) {
            Some(parts.pop()?.to_owned())
        } else {
            None
        };
        let stem = parts.pop()?;
        if stem.contains('.') || stem == ".." {
            return None;
        }
        let mut file = self.root.clone();
        for part in parts {
            if part == "." || part == ".." {
                return None;
            }
            file.push(part);
        }
        file.push(format!("{stem}.jsonl"));
        let name = file.file_name()?.to_str()?;
        if matches!(self.format, Format::Codex) && !name.starts_with("rollout-") {
            return None;
        }
        Some((file, view))
    }

    fn directory(&self, p: &VPath) -> PathBuf {
        self.root
            .join(p.as_str().strip_prefix("/sessions/").unwrap_or(""))
    }

    fn entry(&self, p: &VPath) -> Result<(FileKind, Option<PathBuf>)> {
        if p.is_root() || p.as_str() == "/sessions" {
            return Ok((FileKind::Dir, None));
        }
        if !p.as_str().starts_with("/sessions/") {
            anyhow::bail!("{}: no such session path", p.as_str());
        }
        if let Some((file, view)) = self.session_file(p) {
            if self.safe_path(&file) && regular_file(&file) {
                return Ok((
                    if view.is_some() {
                        FileKind::File
                    } else {
                        FileKind::Dir
                    },
                    Some(file),
                ));
            }
        }
        let dir = self.directory(p);
        if self.safe_path(&dir) && dir.is_dir() {
            return Ok((FileKind::Dir, None));
        }
        anyhow::bail!("{}: no such session path", p.as_str())
    }

    fn safe_path(&self, path: &Path) -> bool {
        let Ok(relative) = path.strip_prefix(&self.root) else {
            return false;
        };
        let mut current = self.root.clone();
        if current.is_symlink() {
            return false;
        }
        for part in relative.components() {
            current.push(part);
            if current.is_symlink() {
                return false;
            }
        }
        true
    }

    fn list(&self, p: &VPath) -> Result<Vec<DirEntry>> {
        if p.is_root() {
            return Ok(vec![DirEntry {
                name: "sessions".into(),
                kind: FileKind::Dir,
                size: None,
            }]);
        }
        let (kind, file) = self.entry(p)?;
        if kind != FileKind::Dir {
            anyhow::bail!("{}: not a directory", p.as_str());
        }
        if file.is_some() {
            return Ok(VIEWS
                .iter()
                .map(|name| DirEntry {
                    name: (*name).into(),
                    kind: FileKind::File,
                    size: None,
                })
                .collect());
        }
        let dir = self.directory(p);
        if !dir.exists() {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let ty = entry.file_type()?;
            if ty.is_symlink() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if ty.is_dir() {
                out.push(DirEntry {
                    name,
                    kind: FileKind::Dir,
                    size: None,
                });
            } else if ty.is_file()
                && Path::new(&name)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("jsonl"))
                && (matches!(self.format, Format::Claude | Format::Pi)
                    || name.starts_with("rollout-"))
            {
                out.push(DirEntry {
                    name: name.trim_end_matches(".jsonl").into(),
                    kind: FileKind::Dir,
                    size: None,
                });
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    fn read(&self, p: &VPath) -> Result<Bytes> {
        let (kind, file) = self.entry(p)?;
        if kind != FileKind::File {
            anyhow::bail!("{}: is a directory", p.as_str());
        }
        let file = file.context("session file missing")?;
        let data = std::fs::read(&file).with_context(|| format!("reading {}", file.display()))?;
        let view = p.as_str().rsplit('/').next().unwrap_or_default();
        if view == "raw.jsonl" {
            return Ok(Bytes::from(data));
        }
        let mut output = Vec::new();
        for line in data.split(|b| *b == b'\n') {
            let Ok(record) = serde_json::from_slice::<Value>(line) else {
                continue;
            };
            let parsed = match view {
                "messages.jsonl" => parse_message(self.format, &record),
                "tool_use.jsonl" => parse_tool_use(self.format, &record),
                "thinking.jsonl" => parse_thinking(self.format, &record),
                _ => None,
            };
            if let Some(value) = parsed {
                serde_json::to_writer(&mut output, &value)?;
                output.push(b'\n');
            }
        }
        Ok(Bytes::from(output))
    }
}

fn regular_file(path: &Path) -> bool {
    path.is_file() && !path.is_symlink()
}

fn parse_message(format: Format, v: &Value) -> Option<Value> {
    match format {
        Format::Claude => {
            let role = v.get("type")?.as_str()?;
            if role != "user" && role != "assistant" {
                return None;
            }
            let message = v.get("message")?;
            let content = message.get("content")?;
            let text: Vec<&str> = match content {
                Value::String(s) => vec![s],
                Value::Array(blocks) => blocks
                    .iter()
                    .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
                    .filter_map(|b| b.get("text").and_then(Value::as_str))
                    .collect(),
                _ => Vec::new(),
            };
            if text.is_empty() {
                return None;
            }
            Some(
                json!({"timestamp":v.get("timestamp"), "id":v.get("uuid"), "role":role, "text":text.join("\n")}),
            )
        }
        Format::Codex => {
            if v.get("type")?.as_str()? != "response_item" {
                return None;
            }
            let payload = v.get("payload")?;
            // Plain sessions carry assistant turns as `{"type":"message","role":"assistant",…}`;
            // orchestrated/dispatched sub-agent turns (Orca task dispatch) instead show up as
            // `{"type":"agent_message","author":…,…}` with no `role` field — both are real, observed
            // on this machine's `~/.codex/sessions`, and both belong in the messages view.
            let kind = payload.get("type")?.as_str()?;
            if kind != "message" && kind != "agent_message" {
                return None;
            }
            let text: Vec<&str> = payload
                .get("content")?
                .as_array()?
                .iter()
                .filter_map(|b| b.get("text").and_then(Value::as_str))
                .collect();
            if text.is_empty() {
                return None;
            }
            let role = payload
                .get("role")
                .cloned()
                .unwrap_or_else(|| payload.get("author").cloned().unwrap_or(Value::Null));
            Some(json!({"timestamp":v.get("timestamp"), "role":role, "text":text.join("\n")}))
        }
        // Pi keeps the chat turn in a `message` envelope with the role inside it, exactly like
        // Claude does — but Pi's blocks are `text`/`thinking`/`toolCall` rather than Claude's
        // `text`/`thinking`/`tool_use`. Only the user and assistant turns are chat turns; the
        // `system` turn carries the harness preamble, which belongs in `raw.jsonl`, not in the
        // message view.
        Format::Pi => {
            let role = v.get("message")?.get("role")?.as_str()?;
            if role != "user" && role != "assistant" {
                return None;
            }
            let content = v.get("message")?.get("content")?;
            let text: Vec<&str> = match content {
                Value::String(s) => vec![s],
                Value::Array(blocks) => blocks
                    .iter()
                    .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
                    .filter_map(|b| b.get("text").and_then(Value::as_str))
                    .collect(),
                _ => Vec::new(),
            };
            if text.is_empty() {
                return None;
            }
            Some(
                json!({"timestamp":v.get("timestamp"), "id":v.get("id"), "role":role, "text":text.join("\n")}),
            )
        }
    }
}

fn parse_tool_use(format: Format, v: &Value) -> Option<Value> {
    match format {
        Format::Claude => {
            let message = v.get("message")?;
            let blocks = message.get("content")?.as_array()?;
            let tools: Vec<Value> = blocks
                .iter()
                .filter(|b| {
                    matches!(
                        b.get("type").and_then(Value::as_str),
                        Some("tool_use" | "tool_result")
                    )
                })
                .map(|b| {
                    json!({"type":b.get("type"), "id":b.get("id").or_else(|| b.get("tool_use_id")),
                    "name":b.get("name"), "input":b.get("input"), "content":b.get("content")})
                })
                .collect();
            if tools.is_empty() {
                None
            } else {
                Some(
                    json!({"timestamp":v.get("timestamp"), "message_id":v.get("uuid"), "tools":tools}),
                )
            }
        }
        Format::Codex => {
            if v.get("type")?.as_str()? != "response_item" {
                return None;
            }
            let p = v.get("payload")?;
            let kind = p.get("type")?.as_str()?;
            if !matches!(
                kind,
                "function_call"
                    | "function_call_output"
                    | "custom_tool_call"
                    | "custom_tool_call_output"
            ) {
                return None;
            }
            Some(
                json!({"timestamp":v.get("timestamp"), "type":kind, "call_id":p.get("call_id"),
                "name":p.get("name"), "arguments":p.get("arguments"), "output":p.get("output")}),
            )
        }
        // Pi's tool activity is a `toolCall` block inside the assistant turn (the call) and a
        // `toolResult` block inside the result turn (the answer).
        Format::Pi => {
            let blocks = v.get("message")?.get("content")?.as_array()?;
            let tools: Vec<Value> = blocks
                .iter()
                .filter(|b| {
                    matches!(
                        b.get("type").and_then(Value::as_str),
                        Some("toolCall" | "toolResult")
                    )
                })
                .map(|b| {
                    json!({"type":b.get("type"), "id":b.get("id"), "name":b.get("name"),
                    "arguments":b.get("arguments"), "content":b.get("content"),
                    "toolCallId":b.get("toolCallId"), "isError":b.get("isError")})
                })
                .collect();
            if tools.is_empty() {
                None
            } else {
                Some(
                    json!({"timestamp":v.get("timestamp"), "message_id":v.get("id"), "tools":tools}),
                )
            }
        }
    }
}

fn parse_thinking(format: Format, v: &Value) -> Option<Value> {
    match format {
        Format::Claude => {
            let blocks = v.get("message")?.get("content")?.as_array()?;
            let text: Vec<&str> = blocks
                .iter()
                .filter(|b| b.get("type").and_then(Value::as_str) == Some("thinking"))
                .filter_map(|b| b.get("thinking").and_then(Value::as_str))
                .collect();
            if text.is_empty() {
                None
            } else {
                Some(
                    json!({"timestamp":v.get("timestamp"), "message_id":v.get("uuid"), "text":text.join("\n")}),
                )
            }
        }
        Format::Codex => {
            if v.get("type")?.as_str()? != "response_item" {
                return None;
            }
            let p = v.get("payload")?;
            if p.get("type")?.as_str()? != "reasoning" {
                return None;
            }
            // On real sessions the vast majority of `reasoning` records carry only
            // `encrypted_content` (the Responses API's opaque reasoning token) — `summary` is an
            // empty array and `content` is absent. Emitting those as `{"summary":[],"content":null}`
            // would flood thinking.jsonl with noise; skip unless there's something actually visible.
            let summary = p
                .get("summary")
                .filter(|s| !matches!(s, Value::Array(a) if a.is_empty()));
            let content = p.get("content");
            if summary.is_none() && content.is_none() {
                return None;
            }
            Some(json!({"timestamp":v.get("timestamp"), "summary":summary, "content":content}))
        }
        // Pi's thinking block carries the text under `thinking` (with an opaque signature beside
        // it), inside the assistant turn's `message` envelope.
        Format::Pi => {
            let blocks = v.get("message")?.get("content")?.as_array()?;
            let text: Vec<&str> = blocks
                .iter()
                .filter(|b| b.get("type").and_then(Value::as_str) == Some("thinking"))
                .filter_map(|b| b.get("thinking").and_then(Value::as_str))
                .collect();
            if text.is_empty() {
                None
            } else {
                Some(
                    json!({"timestamp":v.get("timestamp"), "message_id":v.get("id"), "text":text.join("\n")}),
                )
            }
        }
    }
}

macro_rules! impl_resource {
    ($name:ident, $id:literal) => {
        #[async_trait]
        impl Resource for $name {
            fn id(&self) -> &'static str {
                $id
            }
            fn caps(&self) -> Caps {
                Caps::read_only()
            }
            async fn stat(&self, p: &VPath, _c: &Caller) -> Result<Metadata> {
                let (kind, _) = self.0.entry(p)?;
                Ok(Metadata {
                    path: p.clone(),
                    kind,
                    size: None,
                    modified: None,
                    content_type: if kind == FileKind::File {
                        Some("application/x-ndjson".into())
                    } else {
                        None
                    },
                })
            }
            async fn read(&self, p: &VPath, _c: &Caller) -> Result<Bytes> {
                self.0.read(p)
            }
            async fn list(&self, p: &VPath, _c: &Caller) -> Result<Vec<DirEntry>> {
                self.0.list(p)
            }
            async fn write(&self, p: &VPath, _data: Bytes, _c: &Caller) -> Result<()> {
                anyhow::bail!("{}: read-only session tree", p.as_str())
            }
            async fn mkdir(&self, p: &VPath, _c: &Caller) -> Result<()> {
                anyhow::bail!("{}: read-only session tree", p.as_str())
            }
            async fn remove(&self, p: &VPath, _recursive: bool, _c: &Caller) -> Result<()> {
                anyhow::bail!("{}: read-only session tree", p.as_str())
            }
            async fn rename(&self, from: &VPath, _to: &VPath, _c: &Caller) -> Result<()> {
                anyhow::bail!("{}: read-only session tree", from.as_str())
            }
        }
    };
}
impl_resource!(ClaudeResource, "claude");
impl_resource!(CodexResource, "codex");
impl_resource!(PiResource, "pi");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_claude_record_kinds() {
        let record = json!({"type":"assistant","timestamp":"now","uuid":"m1","message":{"content":[
            {"type":"thinking","thinking":"reason"},
            {"type":"text","text":"answer"},
            {"type":"tool_use","id":"t1","name":"Read","input":{"file_path":"a"}}
        ]}});
        assert_eq!(
            parse_message(Format::Claude, &record).unwrap()["text"],
            "answer"
        );
        assert_eq!(
            parse_tool_use(Format::Claude, &record).unwrap()["tools"][0]["name"],
            "Read"
        );
        assert_eq!(
            parse_thinking(Format::Claude, &record).unwrap()["text"],
            "reason"
        );
    }

    #[test]
    fn parses_codex_record_kinds() {
        let msg = json!({"type":"response_item","timestamp":"now","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}});
        let tool = json!({"type":"response_item","timestamp":"now","payload":{"type":"function_call","name":"exec_command","call_id":"c1","arguments":"{}"}});
        let thought = json!({"type":"response_item","timestamp":"now","payload":{"type":"reasoning","summary":[{"type":"summary_text","text":"plan"}]}});
        assert_eq!(
            parse_message(Format::Codex, &msg).unwrap()["text"],
            "answer"
        );
        assert_eq!(
            parse_tool_use(Format::Codex, &tool).unwrap()["call_id"],
            "c1"
        );
        assert_eq!(
            parse_thinking(Format::Codex, &thought).unwrap()["summary"][0]["text"],
            "plan"
        );
    }

    #[tokio::test]
    async fn resource_exposes_session_views_and_rejects_writes() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("agentvfs-sessions-{}-{nonce}", std::process::id()));
        let session_dir = root.join("2026/09/27");
        std::fs::create_dir_all(&session_dir).unwrap();
        let file = session_dir.join("rollout-example.jsonl");
        std::fs::write(&file, b"{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":[{\"text\":\"hello\"}]}}\ninvalid\n").unwrap();
        let resource = CodexResource::from_root(&root);
        let p = VPath::new("/sessions/2026/09/27/rollout-example/messages.jsonl");
        let data = resource.read(&p, &Caller::default()).await.unwrap();
        assert_eq!(String::from_utf8(data.to_vec()).unwrap().lines().count(), 1);
        assert_eq!(
            resource
                .list(
                    &VPath::new("/sessions/2026/09/27/rollout-example"),
                    &Caller::default()
                )
                .await
                .unwrap()
                .len(),
            4
        );
        assert!(resource
            .write(&p, Bytes::new(), &Caller::default())
            .await
            .is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn claude_nested_session_exposes_parsed_views() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("agentvfs-claude-{}-{nonce}", std::process::id()));
        let dir = root.join("project/subagents");
        std::fs::create_dir_all(&dir).unwrap();
        let source = concat!(
            "{\"type\":\"user\",\"uuid\":\"u1\",\"message\":{\"content\":\"hello\"}}\n",
            "{\"type\":\"assistant\",\"uuid\":\"a1\",\"message\":{\"content\":[",
            "{\"type\":\"thinking\",\"thinking\":\"plan\"},",
            "{\"type\":\"text\",\"text\":\"answer\"},",
            "{\"type\":\"tool_use\",\"id\":\"t1\",\"name\":\"Read\",\"input\":{}}]}}\n"
        );
        std::fs::write(dir.join("agent-one.jsonl"), source).unwrap();
        let resource = ClaudeResource::from_root(&root);
        let caller = Caller::default();
        let session = "/sessions/project/subagents/agent-one";
        let entries = resource.list(&VPath::new(session), &caller).await.unwrap();
        assert_eq!(entries.len(), 4);
        for (view, expected) in [
            ("messages.jsonl", 2),
            ("tool_use.jsonl", 1),
            ("thinking.jsonl", 1),
        ] {
            let path = VPath::new(&format!("{session}/{view}"));
            let bytes = resource.read(&path, &caller).await.unwrap();
            assert_eq!(
                bytes
                    .split(|b| *b == b'\n')
                    .filter(|s| !s.is_empty())
                    .count(),
                expected
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlinked_session_cannot_escape_root() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("agentvfs-links-{}-{nonce}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        std::os::unix::fs::symlink("/etc", root.join("outside")).unwrap();
        let resource = ClaudeResource::from_root(&root);
        assert!(resource
            .list(&VPath::new("/sessions/outside"), &Caller::default())
            .await
            .is_err());
        // The session root's directory listing skips symlinked entries outright — `outside` is the
        // only entry under `root`, so once it's filtered the listing comes back empty.
        assert!(resource
            .list(&VPath::new("/sessions"), &Caller::default())
            .await
            .unwrap()
            .is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }
}
