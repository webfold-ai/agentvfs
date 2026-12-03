//! The command layer + a tiny pipeline interpreter.
//!
//! Agents already know bash, so the interface is bash — but a deliberately small subset:
//! pipelines (`a | b | c`), one trailing redirect (`> /path`), glob expansion (`*`, `?`, `[…]`),
//! and basic single/double quoting. **No** subshells, control flow, functions, env vars, or
//! command substitution (yet) — that corpus is exactly what LLMs over-reach with; v1 stays
//! predictable. Builtins ([`cat`], [`ls`], [`echo`], [`grep`], [`wc`], [`head`], [`cp`]) are thin
//! wrappers over [`crate::Workspace`] ops; you can [`CommandRegistry::register`] more, and override
//! a command for a specific resource and/or file extension (e.g. `cat` on a `.parquet` in an `s3`
//! resource → render rows as JSON instead of raw bytes).

use crate::{Caller, Result, VPath, Workspace};
use async_trait::async_trait;
use bytes::Bytes;
use std::{collections::HashMap, sync::Arc};

/// Per-call context handed to a [`Command`]: the workspace (for VFS ops + recursion) and the caller.
pub struct CommandCtx<'a> {
    pub ws: &'a Workspace,
    pub caller: &'a Caller,
}

/// A registered command. `run` gets the joined `stdin` of the previous stage (empty for the first).
// async_trait adds #[must_use] to methods already returning a must-use Future.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait Command: Send + Sync {
    async fn run(&self, args: &[String], stdin: Bytes, ctx: &CommandCtx<'_>) -> Result<Bytes>;
}

/// Where a registration applies. Most specific match wins: `(name, resource, ext)` → `(name, resource)`
/// → `(name, ext)` → `(name)` (global).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CmdScope {
    Global,
    Resource(String),
    Ext(String),
    ResourceExt { resource: String, ext: String },
}

#[derive(Default, Clone)]
pub struct CommandRegistry {
    cmds: HashMap<(String, CmdScope), Arc<dyn Command>>,
}

impl CommandRegistry {
    #[must_use]
    pub fn with_builtins() -> Self {
        let mut r = Self::default();
        r.register("cat", CmdScope::Global, Arc::new(builtins::Cat));
        r.register("ls", CmdScope::Global, Arc::new(builtins::Ls));
        r.register("echo", CmdScope::Global, Arc::new(builtins::Echo));
        r.register("grep", CmdScope::Global, Arc::new(builtins::Grep));
        r.register("wc", CmdScope::Global, Arc::new(builtins::Wc));
        r.register("page", CmdScope::Global, Arc::new(builtins::Page));
        r.register("head", CmdScope::Global, Arc::new(builtins::Head));
        r.register("cp", CmdScope::Global, Arc::new(builtins::Cp));
        // TODO: mv, rm, mkdir, find, tail, cut, sort, uniq, jq(-ish), sed(-ish)
        r
    }

    pub fn register(&mut self, name: &str, scope: CmdScope, cmd: Arc<dyn Command>) {
        self.cmds.insert((name.to_owned(), scope), cmd);
    }

    /// Look up `name`, preferring an override for `(resource, ext)`.
    #[must_use]
    pub fn lookup(
        &self,
        name: &str,
        resource: Option<&str>,
        ext: Option<&str>,
    ) -> Option<Arc<dyn Command>> {
        let n = name.to_owned();
        let try_scope = |s: CmdScope| self.cmds.get(&(n.clone(), s)).cloned();
        match (resource, ext) {
            (Some(r), Some(e)) => try_scope(CmdScope::ResourceExt {
                resource: r.to_owned(),
                ext: e.to_owned(),
            })
            .or_else(|| try_scope(CmdScope::Resource(r.to_owned())))
            .or_else(|| try_scope(CmdScope::Ext(e.to_owned()))),
            (Some(r), None) => try_scope(CmdScope::Resource(r.to_owned())),
            (None, Some(e)) => try_scope(CmdScope::Ext(e.to_owned())),
            (None, None) => None,
        }
        .or_else(|| try_scope(CmdScope::Global))
    }
}

// ── the interpreter ─────────────────────────────────────────────────────────

/// One thing a command line can produce: stdout bytes (and, if there was a `> /path`, the path it was
/// written to). The CLI prints `stdout` when there's no redirect.
#[derive(Debug, Clone)]
pub struct ExecOutput {
    pub stdout: Bytes,
    pub redirected_to: Option<VPath>,
}

pub use telos_shell::ShellDenied;

pub async fn run_pipeline(ws: &Workspace, cmdline: &str) -> Result<ExecOutput> {
    run_pipeline_with_grants(ws, cmdline, None).await
}

pub async fn run_pipeline_with_grants(
    ws: &Workspace,
    cmdline: &str,
    grants: Option<&[String]>,
) -> Result<ExecOutput> {
    let (stdout, redirect) = telos_shell::run_pipeline(ws, cmdline, grants).await?;
    Ok(ExecOutput {
        stdout,
        redirected_to: redirect.as_deref().map(VPath::new),
    })
}

impl telos_shell::PipelineHost for Workspace {
    type Buffer = Bytes;
    type Error = anyhow::Error;

    async fn command(&self, name: &str, args: &[String], stdin: Bytes) -> Result<Bytes> {
        let expanded = expand_globs(self, args).await;
        let (resource, ext) = first_path_hint(self, &expanded);
        let cmd = self
            .commands
            .lookup(name, resource.as_deref(), ext.as_deref())
            .ok_or_else(|| anyhow::anyhow!("agentvfs: command not found: {name}"))?;
        let ctx = CommandCtx {
            ws: self,
            caller: &self.caller,
        };
        cmd.run(&expanded, stdin, &ctx).await
    }

    async fn redirect(&self, path: &str, bytes: Bytes) -> Result<()> {
        self.write(&VPath::new(path), bytes).await
    }
}

/// Expand any arg containing a glob metachar by `list`ing the parent dir in the VFS and matching.
async fn expand_globs(ws: &Workspace, args: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for a in args {
        if !a.contains(['*', '?', '[']) || !a.starts_with('/') {
            out.push(a.clone());
            continue;
        }
        let p = VPath::new(a);
        let Some((parent, pat)) = p.split_last() else {
            out.push(a.clone());
            continue;
        };
        let Ok(pattern) = glob::Pattern::new(&pat) else {
            out.push(a.clone());
            continue;
        };
        match ws.list(&parent).await {
            Ok(entries) => {
                let mut matched: Vec<String> = entries
                    .iter()
                    .filter(|e| pattern.matches(&e.name))
                    .map(|e| parent.join(&e.name).as_str().to_owned())
                    .collect();
                if matched.is_empty() {
                    out.push(a.clone()); // bash leaves an unmatched glob literal
                } else {
                    matched.sort();
                    out.append(&mut matched);
                }
            }
            Err(_) => out.push(a.clone()),
        }
    }
    out
}

/// `(resource_id, ext)` of the first arg that looks like a VFS path under a real mount — for command overrides.
fn first_path_hint(ws: &Workspace, args: &[String]) -> (Option<String>, Option<String>) {
    for a in args {
        if !a.starts_with('/') {
            continue;
        }
        let p = VPath::new(a);
        if let Ok((r, _rel)) = ws.resolve(&p) {
            return (Some(r.id().to_owned()), p.ext());
        }
    }
    (None, None)
}

// ── builtins ────────────────────────────────────────────────────────────────

pub(crate) mod builtins {
    use super::{Bytes, Command, CommandCtx};
    use crate::{Result, VPath};
    use async_trait::async_trait;

    fn s(b: &Bytes) -> String {
        String::from_utf8_lossy(b).into_owned()
    }
    fn paths(args: &[String]) -> impl Iterator<Item = &String> {
        args.iter().filter(|a| !a.starts_with('-'))
    }

    /// `cat /a /b ...` — concatenate the named files (and stdin, if any, last).
    pub struct Cat;
    #[async_trait]
    impl Command for Cat {
        async fn run(&self, args: &[String], stdin: Bytes, ctx: &CommandCtx<'_>) -> Result<Bytes> {
            let mut out = Vec::new();
            for a in paths(args) {
                out.extend_from_slice(&ctx.ws.read(&VPath::new(a)).await?);
            }
            out.extend_from_slice(&stdin);
            Ok(Bytes::from(out))
        }
    }

    /// `ls [/dir ...]` — one name per line (dirs get a trailing `/`).
    pub struct Ls;
    #[async_trait]
    impl Command for Ls {
        async fn run(&self, args: &[String], _stdin: Bytes, ctx: &CommandCtx<'_>) -> Result<Bytes> {
            let targets: Vec<VPath> = {
                let v: Vec<VPath> = paths(args).map(|a| VPath::new(a)).collect();
                if v.is_empty() {
                    vec![VPath::new("/")]
                } else {
                    v
                }
            };
            let mut out = String::new();
            for t in targets {
                for e in ctx.ws.list(&t).await? {
                    out.push_str(&e.name);
                    if matches!(e.kind, crate::FileKind::Dir) {
                        out.push('/');
                    }
                    out.push('\n');
                }
            }
            Ok(Bytes::from(out))
        }
    }

    /// `echo a b c` — print the args joined by spaces + `\n`.
    pub struct Echo;
    #[async_trait]
    impl Command for Echo {
        async fn run(
            &self,
            args: &[String],
            _stdin: Bytes,
            _ctx: &CommandCtx<'_>,
        ) -> Result<Bytes> {
            let mut newline = true;
            let mut words = args;
            while let Some((flag, rest)) = words.split_first() {
                match flag.as_str() {
                    "-n" => newline = false,
                    "-E" => {}
                    _ => break,
                }
                words = rest;
            }
            let mut output = words.join(" ");
            if newline {
                output.push('\n');
            }
            Ok(Bytes::from(output))
        }
    }

    /// `grep PATTERN [/file ...]` — substring match (no regex yet), over the named files or stdin.
    pub struct Grep;
    #[async_trait]
    impl Command for Grep {
        async fn run(&self, args: &[String], stdin: Bytes, ctx: &CommandCtx<'_>) -> Result<Bytes> {
            let mut it = paths(args);
            let pat = it
                .next()
                .ok_or_else(|| anyhow::anyhow!("grep: missing PATTERN"))?
                .clone();
            let files: Vec<&String> = it.collect();
            let mut out = String::new();
            let mut push_matches = |text: &str| {
                for line in text.lines() {
                    if line.contains(&pat) {
                        out.push_str(line);
                        out.push('\n');
                    }
                }
            };
            if files.is_empty() {
                push_matches(&s(&stdin));
            } else {
                for f in files {
                    push_matches(&s(&ctx.ws.read(&VPath::new(f)).await?));
                }
            }
            Ok(Bytes::from(out))
        }
    }

    /// `wc [-l] [/file ...]` — `-l` = line count; default = "lines words bytes"; reads files or stdin.
    pub struct Wc;
    #[async_trait]
    impl Command for Wc {
        async fn run(&self, args: &[String], stdin: Bytes, ctx: &CommandCtx<'_>) -> Result<Bytes> {
            let lines_only = args.iter().any(|a| a == "-l");
            let text = {
                let files: Vec<&String> = paths(args).collect();
                if files.is_empty() {
                    s(&stdin)
                } else {
                    let mut t = String::new();
                    for f in files {
                        t.push_str(&s(&ctx.ws.read(&VPath::new(f)).await?));
                    }
                    t
                }
            };
            // `wc -l` counts newline *characters* (so a file with no trailing `\n` has one fewer
            // "line" than `str::lines()` would yield) — match coreutils, which the tests expect.
            let l = text.bytes().filter(|&b| b == b'\n').count();
            if lines_only {
                Ok(Bytes::from(format!("{l}\n")))
            } else {
                let w = text.split_whitespace().count();
                let b = text.len();
                Ok(Bytes::from(format!("{l} {w} {b}\n")))
            }
        }
    }

    /// Read a byte range from a saved result without putting the entire file in the tool response.
    pub struct Page;
    #[async_trait]
    impl Command for Page {
        async fn run(&self, args: &[String], _stdin: Bytes, ctx: &CommandCtx<'_>) -> Result<Bytes> {
            let [path, offset, limit] = args else {
                anyhow::bail!("usage: page PATH OFFSET BYTE_COUNT");
            };
            ctx.ws
                .read_page(&VPath::new(path), offset.parse()?, limit.parse()?)
                .await
        }
    }

    /// `head [-n N] [/file ...]` — first N lines (default 10) of each file or stdin.
    pub struct Head;
    #[async_trait]
    impl Command for Head {
        async fn run(&self, args: &[String], stdin: Bytes, ctx: &CommandCtx<'_>) -> Result<Bytes> {
            let n: usize = args
                .windows(2)
                .find(|w| w[0] == "-n")
                .and_then(|w| w[1].parse().ok())
                .unwrap_or(10);
            let text = {
                let files: Vec<&String> = paths(args)
                    .filter(|a| a.parse::<usize>().is_err())
                    .collect();
                if files.is_empty() {
                    s(&stdin)
                } else {
                    let mut t = String::new();
                    for f in files {
                        t.push_str(&s(&ctx.ws.read(&VPath::new(f)).await?));
                    }
                    t
                }
            };
            Ok(Bytes::from(
                text.lines().take(n).collect::<Vec<_>>().join("\n") + "\n",
            ))
        }
    }

    /// `cp /src /dst` — copy across resources if needed (read+write; never an in-place cross-mount rename).
    pub struct Cp;
    #[async_trait]
    impl Command for Cp {
        async fn run(&self, args: &[String], _stdin: Bytes, ctx: &CommandCtx<'_>) -> Result<Bytes> {
            let p: Vec<&String> = paths(args).collect();
            let [src, dst] = p.as_slice() else {
                anyhow::bail!("cp: usage: cp /src /dst");
            };
            ctx.ws.copy(&VPath::new(src), &VPath::new(dst)).await?;
            Ok(Bytes::new())
        }
    }
}
