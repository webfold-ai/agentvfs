//! `agentvfs` — a unified virtual filesystem for AI agents.
//!
//! Mount many backends — RAM, Disk, S3-compatible storage (RustFS/R2/Wasabi/SeaweedFS),
//! GitHub, the Iceberg lakehouse (via Spice), the `mem` memory layer, the `ferrousgate`
//! MCP tool catalog — **side-by-side under one tree**, and let agents touch all of them
//! with the same handful of Unix/bash tools (`cat`, `grep`, `cp`, `ls`, `wc`, `jq`, pipes,
//! redirects, globs). It's a *simulated* environment: the agent sees one filesystem; a
//! dispatcher routes each op to the resource that owns the path, with a read-cache in
//! front of the slow remote ones. Commands are pluggable (register `summarize`; override
//! `cat` for Parquet-in-S3 to render rows as JSON). Workspaces are portable —
//! `snapshot` / `restore` / `clone`.
//!
//! A Rust take on the idea behind **[strukto-ai/mirage](https://github.com/strukto-ai/mirage)**
//! (Apache-2.0) — a clean-room reimplementation of the concept, adapted to this platform.
//!
//! Layout: [`Workspace`] = the mount table + path resolution + `execute(cmdline)`; the
//! [`Resource`] trait (a backend that presents as a subtree) lives here too; the command
//! layer + the tiny pipeline interpreter are in [`shell`]; the resource impls (RAM + Disk
//! real; the rest feature-gated stubs) are in [`resources`].

// Tests lean on `.expect(...)` / `.unwrap()` for setup — fine in test code; relax there only.
#![cfg_attr(test, allow(clippy::expect_used, clippy::unwrap_used, clippy::panic))]

pub mod resources;
pub mod shell;

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

pub use shell::{Command, CommandCtx, CommandRegistry, ExecOutput};

/// Crate-wide result.
pub type Result<T> = anyhow::Result<T>;

// ── identity ────────────────────────────────────────────────────────────────

/// The caller, threaded to every [`Resource`] op. Resources that touch tenant data
/// (lakehouse, mem, ferrousgate-tools) **must** call through `ferrousgate` with this —
/// same confused-deputy concern as `context-primer`. Scratch resources (RAM/Disk per
/// agent-run) ignore it.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Caller {
    /// OIDC subject (from Logto), if any.
    #[serde(default)]
    pub subject: Option<String>,
    /// Bearer token forwarded to ferrousgate-backed resources.
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default)]
    pub tenant: Option<String>,
}

// ── paths ───────────────────────────────────────────────────────────────────

/// An absolute, normalised VFS path (`/`-separated, no `.`/`..`, leading `/`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct VPath(String);

impl VPath {
    /// Normalise an input path (resolves `.`/`..`, collapses `//`, ensures a leading `/`).
    #[must_use]
    pub fn new(s: &str) -> Self {
        let mut out: Vec<&str> = Vec::new();
        for seg in s.split('/') {
            match seg {
                "" | "." => {}
                ".." => {
                    out.pop();
                }
                other => out.push(other),
            }
        }
        Self(format!("/{}", out.join("/")))
    }
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
    #[must_use]
    pub fn is_root(&self) -> bool {
        self.0 == "/"
    }
    /// `("/parent", "name")` — `None` for the root.
    #[must_use]
    pub fn split_last(&self) -> Option<(VPath, String)> {
        if self.is_root() {
            return None;
        }
        let (parent, name) = self.0.rsplit_once('/').unwrap_or(("", self.0.as_str()));
        Some((
            VPath::new(if parent.is_empty() { "/" } else { parent }),
            name.to_owned(),
        ))
    }
    #[must_use]
    pub fn join(&self, child: &str) -> Self {
        VPath::new(&format!("{}/{}", self.0, child))
    }
    /// File extension (lowercased, no dot), e.g. `parquet`, `json`, `csv` — for command overrides.
    #[must_use]
    pub fn ext(&self) -> Option<String> {
        self.0
            .rsplit('/')
            .next()?
            .rsplit_once('.')
            .map(|(_, e)| e.to_ascii_lowercase())
    }
}

// ── filesystem types ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    File,
    Dir,
    /// A resource-specific virtual node (e.g. a `ferrousgate` tool, an SQL "view") — readable/writable per its semantics.
    Special,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Metadata {
    pub path: VPath,
    pub kind: FileKind,
    /// Bytes, if known/applicable.
    #[serde(default)]
    pub size: Option<u64>,
    /// RFC-3339, if the backend tracks it.
    #[serde(default)]
    pub modified: Option<String>,
    /// Backend-specific MIME/format hint (e.g. `application/parquet`) — feeds command overrides.
    #[serde(default)]
    pub content_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirEntry {
    pub name: String,
    pub kind: FileKind,
    #[serde(default)]
    pub size: Option<u64>,
}

/// Which operations a [`Resource`] supports — backends are often partial (read-only S3 bucket,
/// no `mkdir` on a flat store, …); the dispatcher errors cleanly instead of half-doing things.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Caps {
    pub read: bool,
    pub write: bool,
    pub list: bool,
    pub mkdir: bool,
    pub remove: bool,
    /// Rename/move *within* this resource (cross-resource moves are always copy+delete by the dispatcher).
    pub rename: bool,
}

impl Caps {
    #[must_use]
    pub const fn read_only() -> Self {
        Self {
            read: true,
            write: false,
            list: true,
            mkdir: false,
            remove: false,
            rename: false,
        }
    }
    #[must_use]
    pub const fn full() -> Self {
        Self {
            read: true,
            write: true,
            list: true,
            mkdir: true,
            remove: true,
            rename: true,
        }
    }
}

// ── the Resource trait ──────────────────────────────────────────────────────

/// A backend that presents as a subtree of the workspace. Paths handed to a `Resource`
/// are **relative to its mountpoint** (already stripped of the mount prefix), root-anchored
/// (`/foo/bar`). Each impl owns its own auth/config (creds via the mount config / env, or —
/// for tenant data — by forwarding the [`Caller`] to ferrousgate).
#[async_trait]
pub trait Resource: Send + Sync {
    /// Short, fixed id, e.g. `"s3"`, `"github"`, `"ram"` — used for command overrides + diagnostics.
    fn id(&self) -> &'static str;
    fn caps(&self) -> Caps;

    async fn stat(&self, path: &VPath, caller: &Caller) -> Result<Metadata>;
    async fn read(&self, path: &VPath, caller: &Caller) -> Result<Bytes>;
    async fn list(&self, path: &VPath, caller: &Caller) -> Result<Vec<DirEntry>>;
    async fn write(&self, path: &VPath, data: Bytes, caller: &Caller) -> Result<()>;
    async fn mkdir(&self, path: &VPath, caller: &Caller) -> Result<()>;
    async fn remove(&self, path: &VPath, recursive: bool, caller: &Caller) -> Result<()>;
    async fn rename(&self, from: &VPath, to: &VPath, caller: &Caller) -> Result<()>;
}

// ── the Workspace (the VFS) ─────────────────────────────────────────────────

/// The virtual filesystem: a mount table (`/work -> RamResource`, `/s3 -> S3Resource`, …),
/// longest-prefix path resolution, a command registry, and `execute(cmdline)`.
pub struct Workspace {
    /// mountpoint (a [`VPath`]) -> resource. Longest matching prefix wins.
    mounts: BTreeMap<VPath, Arc<dyn Resource>>,
    pub(crate) commands: CommandRegistry,
    pub(crate) caller: Caller,
}

impl Workspace {
    #[must_use]
    pub fn new() -> Self {
        Self {
            mounts: BTreeMap::new(),
            commands: CommandRegistry::with_builtins(),
            caller: Caller::default(),
        }
    }

    #[must_use]
    pub fn caller(mut self, caller: Caller) -> Self {
        self.caller = caller;
        self
    }

    /// Mount `resource` at `at` (e.g. `"/s3"`). Returns `self` for chaining.
    #[must_use]
    pub fn mount(mut self, at: &str, resource: Arc<dyn Resource>) -> Self {
        self.mounts.insert(VPath::new(at), resource);
        self
    }

    /// Resolve a workspace path to `(resource, relative_path)` — longest mountpoint prefix wins.
    pub fn resolve(&self, path: &VPath) -> Result<(Arc<dyn Resource>, VPath)> {
        // BTreeMap is sorted; the longest matching prefix is the last one that's a prefix.
        let best = self
            .mounts
            .iter()
            .filter(|(mp, _)| {
                path.as_str() == mp.as_str()
                    || path.as_str().starts_with(&format!("{}/", mp.as_str()))
                    || mp.is_root()
            })
            .max_by_key(|(mp, _)| mp.as_str().len());
        let Some((mp, res)) = best else {
            anyhow::bail!("no resource mounted for {}", path.as_str());
        };
        let rel = if mp.is_root() {
            path.clone()
        } else {
            VPath::new(path.as_str().strip_prefix(mp.as_str()).unwrap_or("/"))
        };
        Ok((Arc::clone(res), rel))
    }

    #[must_use]
    pub fn mountpoints(&self) -> Vec<VPath> {
        self.mounts.keys().cloned().collect()
    }

    /// Register / override a command (optionally scoped to a resource id and/or file extension).
    pub fn register_command(&mut self, name: &str, scope: shell::CmdScope, cmd: Arc<dyn Command>) {
        self.commands.register(name, scope, cmd);
    }

    /// Run a bash-subset command line (`cmd args | cmd args > /path`, with globs) against the VFS.
    pub async fn execute(&self, cmdline: &str) -> Result<ExecOutput> {
        shell::run_pipeline(self, cmdline).await
    }

    // direct ops (the command builtins are thin wrappers over these) -------------------------------

    pub async fn read(&self, path: &VPath) -> Result<Bytes> {
        let (r, rel) = self.resolve(path)?;
        if !r.caps().read {
            anyhow::bail!("{}: resource {} is not readable", path.as_str(), r.id());
        }
        r.read(&rel, &self.caller).await
    }
    pub async fn write(&self, path: &VPath, data: Bytes) -> Result<()> {
        let (r, rel) = self.resolve(path)?;
        if !r.caps().write {
            anyhow::bail!("{}: resource {} is read-only", path.as_str(), r.id());
        }
        r.write(&rel, data, &self.caller).await
    }
    pub async fn list(&self, path: &VPath) -> Result<Vec<DirEntry>> {
        let (r, rel) = self.resolve(path)?;
        if !r.caps().list {
            anyhow::bail!(
                "{}: resource {} does not support listing",
                path.as_str(),
                r.id()
            );
        }
        r.list(&rel, &self.caller).await
    }
    pub async fn stat(&self, path: &VPath) -> Result<Metadata> {
        let (r, rel) = self.resolve(path)?;
        r.stat(&rel, &self.caller).await
    }
    /// Copy `src` -> `dst`, crossing resources if needed (read+write — never an in-place rename across mounts).
    pub async fn copy(&self, src: &VPath, dst: &VPath) -> Result<()> {
        let data = self.read(src).await?;
        self.write(dst, data).await
    }

    // snapshot / restore — portable workspaces -----------------------------------------------------

    /// Snapshot the whole tree to a tar writer (so an agent run can be moved/replayed).
    /// TODO: walk every mount, stream into `tar::Builder`. (Stub — needs the `tar` dep.)
    // `async` is kept deliberately — the real impl walks the mounts via `Resource::read` (async).
    #[allow(clippy::unused_async)]
    pub async fn snapshot<W: std::io::Write + Send>(&self, _into: W) -> Result<()> {
        anyhow::bail!(
            "snapshot not implemented yet — walk the mounts into a tar (TODO: add the `tar` dep)"
        )
    }
    /// Restore a tree from a tar reader into a fresh workspace. TODO.
    #[allow(clippy::unused_async)] // ditto — the real impl `Resource::write`s each entry
    pub async fn restore<R: std::io::Read + Send>(_from: R) -> Result<Self> {
        anyhow::bail!("restore not implemented yet")
    }
}

impl Default for Workspace {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vpath_normalises() {
        assert_eq!(VPath::new("/a/./b/../c//d").as_str(), "/a/c/d");
        assert_eq!(VPath::new("a/b").as_str(), "/a/b");
        assert_eq!(VPath::new("/").as_str(), "/");
        assert_eq!(VPath::new("/x/y.parquet").ext().as_deref(), Some("parquet"));
        assert_eq!(VPath::new("/x/y").ext(), None);
        assert_eq!(
            VPath::new("/a/b/c").split_last(),
            Some((VPath::new("/a/b"), "c".to_owned()))
        );
    }

    #[tokio::test]
    async fn longest_prefix_resolution_and_ram_roundtrip() {
        use crate::resources::RamResource;
        let ws = Workspace::new()
            .mount("/", Arc::new(RamResource::new()))
            .mount("/s3", Arc::new(RamResource::new())); // pretend; just testing resolution
                                                         // a path under /s3 resolves to the /s3 resource, relative-rooted
        let (r, rel) = ws.resolve(&VPath::new("/s3/logs/a.json")).expect("resolve");
        assert_eq!(r.id(), "ram");
        assert_eq!(rel.as_str(), "/logs/a.json");
        // a path elsewhere resolves to the root resource, with its full path
        let (_r, rel) = ws
            .resolve(&VPath::new("/work/scratch.txt"))
            .expect("resolve");
        assert_eq!(rel.as_str(), "/work/scratch.txt");
        // write then read through the workspace API
        ws.write(&VPath::new("/work/hi.txt"), Bytes::from_static(b"hello"))
            .await
            .expect("write");
        assert_eq!(
            ws.read(&VPath::new("/work/hi.txt")).await.expect("read"),
            Bytes::from_static(b"hello")
        );
    }
}
