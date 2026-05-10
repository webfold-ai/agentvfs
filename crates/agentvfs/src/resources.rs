//! The resource catalog — backends that present as a subtree.
//!
//! - [`RamResource`] (always available) — an in-memory tree; the per-agent-run scratch space and the
//!   test fixture. Mirrors Mirage's `RAMResource`.
//! - [`DiskResource`] (`disk` feature, default) — a real local directory, sandboxed to its root.
//! - feature-gated **stubs** for the remote backends — `S3Resource` (`s3` — RustFS/R2/Wasabi/SeaweedFS),
//!   `GitHubResource` (`github` — mount a repo's tree), `LakehouseResource` (`lakehouse` — Iceberg via
//!   Spice; `cat /lake/ns/table.parquet | jq …` ⇒ a SQL query under the hood), `MemResource` (`mem` —
//!   the memory layer as files), `FerrousgateResource` (`ferrousgate` — the MCP tool catalog as files:
//!   write args, read results). Each has the right `id()`/`caps()` and method shapes; the bodies
//!   `bail!` with what they'd do. Tenant-data resources MUST forward the `Caller` to ferrousgate.

use crate::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
use async_trait::async_trait;
use bytes::Bytes;
use std::collections::BTreeMap;

// ── RamResource ─────────────────────────────────────────────────────────────

#[derive(Clone)]
enum RamNode {
    File(Bytes),
    Dir,
}

/// An in-memory filesystem. `Workspace.mount("/work", Arc::new(RamResource::new()))`.
pub struct RamResource {
    nodes: tokio::sync::Mutex<BTreeMap<VPath, RamNode>>,
}

impl RamResource {
    #[must_use]
    pub fn new() -> Self {
        let mut m = BTreeMap::new();
        m.insert(VPath::new("/"), RamNode::Dir);
        Self { nodes: tokio::sync::Mutex::new(m) }
    }
    fn ensure_parents(m: &mut BTreeMap<VPath, RamNode>, path: &VPath) {
        let mut p = path.clone();
        while let Some((parent, _)) = p.split_last() {
            m.entry(parent.clone()).or_insert(RamNode::Dir);
            p = parent;
        }
    }
    fn is_dir(m: &BTreeMap<VPath, RamNode>, path: &VPath) -> bool {
        path.is_root() || matches!(m.get(path), Some(RamNode::Dir))
    }
}

impl Default for RamResource {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Resource for RamResource {
    fn id(&self) -> &str {
        "ram"
    }
    fn caps(&self) -> Caps {
        Caps::full()
    }

    async fn stat(&self, path: &VPath, _c: &Caller) -> Result<Metadata> {
        let m = self.nodes.lock().await;
        match (path.is_root(), m.get(path)) {
            (true, _) | (_, Some(RamNode::Dir)) => Ok(Metadata { path: path.clone(), kind: FileKind::Dir, size: None, modified: None, content_type: None }),
            (_, Some(RamNode::File(b))) => {
                Ok(Metadata { path: path.clone(), kind: FileKind::File, size: Some(b.len() as u64), modified: None, content_type: None })
            }
            _ => anyhow::bail!("{}: no such file or directory", path.as_str()),
        }
    }
    async fn read(&self, path: &VPath, _c: &Caller) -> Result<Bytes> {
        match self.nodes.lock().await.get(path) {
            Some(RamNode::File(b)) => Ok(b.clone()),
            Some(RamNode::Dir) => anyhow::bail!("{}: is a directory", path.as_str()),
            None => anyhow::bail!("{}: no such file", path.as_str()),
        }
    }
    async fn list(&self, path: &VPath, _c: &Caller) -> Result<Vec<DirEntry>> {
        let m = self.nodes.lock().await;
        if !Self::is_dir(&m, path) {
            anyhow::bail!("{}: not a directory", path.as_str());
        }
        let prefix = if path.is_root() { "/".to_owned() } else { format!("{}/", path.as_str()) };
        let mut out = Vec::new();
        for (k, v) in m.iter() {
            if k == path {
                continue;
            }
            if let Some(rest) = k.as_str().strip_prefix(&prefix) {
                if !rest.is_empty() && !rest.contains('/') {
                    out.push(DirEntry {
                        name: rest.to_owned(),
                        kind: match v {
                            RamNode::Dir => FileKind::Dir,
                            RamNode::File(_) => FileKind::File,
                        },
                        size: if let RamNode::File(b) = v { Some(b.len() as u64) } else { None },
                    });
                }
            }
        }
        Ok(out)
    }
    async fn write(&self, path: &VPath, data: Bytes, _c: &Caller) -> Result<()> {
        let mut m = self.nodes.lock().await;
        if matches!(m.get(path), Some(RamNode::Dir)) {
            anyhow::bail!("{}: is a directory", path.as_str());
        }
        Self::ensure_parents(&mut m, path);
        m.insert(path.clone(), RamNode::File(data));
        Ok(())
    }
    async fn mkdir(&self, path: &VPath, _c: &Caller) -> Result<()> {
        let mut m = self.nodes.lock().await;
        if matches!(m.get(path), Some(RamNode::File(_))) {
            anyhow::bail!("{}: file exists", path.as_str());
        }
        Self::ensure_parents(&mut m, path);
        m.entry(path.clone()).or_insert(RamNode::Dir);
        Ok(())
    }
    async fn remove(&self, path: &VPath, recursive: bool, _c: &Caller) -> Result<()> {
        let mut m = self.nodes.lock().await;
        if path.is_root() {
            anyhow::bail!("refusing to remove the resource root");
        }
        match m.get(path) {
            None => anyhow::bail!("{}: no such file or directory", path.as_str()),
            Some(RamNode::File(_)) => {
                m.remove(path);
            }
            Some(RamNode::Dir) => {
                let kid = format!("{}/", path.as_str());
                let children: Vec<VPath> = m.keys().filter(|k| k.as_str().starts_with(&kid)).cloned().collect();
                if !children.is_empty() && !recursive {
                    anyhow::bail!("{}: directory not empty", path.as_str());
                }
                for k in children {
                    m.remove(&k);
                }
                m.remove(path);
            }
        }
        Ok(())
    }
    async fn rename(&self, from: &VPath, to: &VPath, _c: &Caller) -> Result<()> {
        let mut m = self.nodes.lock().await;
        let prefix = format!("{}/", from.as_str());
        let moves: Vec<(VPath, VPath)> = m
            .keys()
            .filter(|k| *k == from || k.as_str().starts_with(&prefix))
            .map(|k| {
                let new = if k == from { to.clone() } else { VPath::new(&format!("{}{}", to.as_str(), &k.as_str()[from.as_str().len()..])) };
                (k.clone(), new)
            })
            .collect();
        if moves.is_empty() {
            anyhow::bail!("{}: no such file or directory", from.as_str());
        }
        Self::ensure_parents(&mut m, to);
        for (old, new) in moves {
            if let Some(v) = m.remove(&old) {
                m.insert(new, v);
            }
        }
        Ok(())
    }
}

// ── DiskResource (feature: disk) ────────────────────────────────────────────

#[cfg(feature = "disk")]
pub use disk::DiskResource;

#[cfg(feature = "disk")]
mod disk {
    use super::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
    use async_trait::async_trait;
    use bytes::Bytes;
    use std::path::{Path, PathBuf};

    /// A real local directory, sandboxed to `root` (VFS paths are normalised, so `..` can't escape).
    pub struct DiskResource {
        root: PathBuf,
    }

    impl DiskResource {
        #[must_use]
        pub fn new(root: impl Into<PathBuf>) -> Self {
            Self { root: root.into() }
        }
        fn host(&self, p: &VPath) -> PathBuf {
            // p is `/foo/bar` (already normalised); strip the leading `/` and join under root.
            self.root.join(p.as_str().trim_start_matches('/'))
        }
        fn kind_of(meta: &std::fs::Metadata) -> FileKind {
            if meta.is_dir() {
                FileKind::Dir
            } else {
                FileKind::File
            }
        }
    }

    #[async_trait]
    impl Resource for DiskResource {
        fn id(&self) -> &str {
            "disk"
        }
        fn caps(&self) -> Caps {
            Caps::full()
        }

        async fn stat(&self, p: &VPath, _c: &Caller) -> Result<Metadata> {
            let h = self.host(p);
            let meta = tokio::fs::metadata(&h).await?;
            let modified = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| format!("{}", d.as_secs())); // TODO: RFC-3339
            Ok(Metadata { path: p.clone(), kind: Self::kind_of(&meta), size: Some(meta.len()), modified, content_type: None })
        }
        async fn read(&self, p: &VPath, _c: &Caller) -> Result<Bytes> {
            Ok(Bytes::from(tokio::fs::read(self.host(p)).await?))
        }
        async fn list(&self, p: &VPath, _c: &Caller) -> Result<Vec<DirEntry>> {
            let mut rd = tokio::fs::read_dir(self.host(p)).await?;
            let mut out = Vec::new();
            while let Some(e) = rd.next_entry().await? {
                let meta = e.metadata().await?;
                out.push(DirEntry { name: e.file_name().to_string_lossy().into_owned(), kind: Self::kind_of(&meta), size: Some(meta.len()) });
            }
            Ok(out)
        }
        async fn write(&self, p: &VPath, data: Bytes, _c: &Caller) -> Result<()> {
            let h = self.host(p);
            if let Some(parent) = h.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            tokio::fs::write(&h, &data).await?;
            Ok(())
        }
        async fn mkdir(&self, p: &VPath, _c: &Caller) -> Result<()> {
            Ok(tokio::fs::create_dir_all(self.host(p)).await?)
        }
        async fn remove(&self, p: &VPath, recursive: bool, _c: &Caller) -> Result<()> {
            let h = self.host(p);
            if h == self.root || h == Path::new("") {
                anyhow::bail!("refusing to remove the resource root");
            }
            let meta = tokio::fs::metadata(&h).await?;
            if meta.is_dir() {
                if recursive {
                    tokio::fs::remove_dir_all(&h).await?;
                } else {
                    tokio::fs::remove_dir(&h).await?;
                }
            } else {
                tokio::fs::remove_file(&h).await?;
            }
            Ok(())
        }
        async fn rename(&self, from: &VPath, to: &VPath, _c: &Caller) -> Result<()> {
            let dst = self.host(to);
            if let Some(parent) = dst.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            Ok(tokio::fs::rename(self.host(from), dst).await?)
        }
    }
}

// ── feature-gated remote-backend stubs ──────────────────────────────────────
// Each carries the right id()/caps() + method shapes; bodies bail! with what they'd do.
// Pattern: `let _ = (path, caller); anyhow::bail!("…not implemented yet — TODO: …")`.

macro_rules! stub_resource {
    ($feat:literal, $name:ident, $id:literal, $caps:expr, $what:literal $(, fields { $($f:ident : $t:ty),* $(,)? })?) => {
        #[cfg(feature = $feat)]
        pub struct $name { $($(pub $f: $t,)*)? }
        #[cfg(feature = $feat)]
        impl $name {
            #[must_use]
            pub fn new($($($f: $t),*)?) -> Self { Self { $($($f,)*)? } }
        }
        #[cfg(feature = $feat)]
        #[async_trait]
        impl Resource for $name {
            fn id(&self) -> &str { $id }
            fn caps(&self) -> Caps { $caps }
            async fn stat(&self, p: &VPath, c: &Caller) -> Result<Metadata> { let _ = (p, c); anyhow::bail!(concat!($id, ": ", $what, " — stat not implemented yet")) }
            async fn read(&self, p: &VPath, c: &Caller) -> Result<Bytes> { let _ = (p, c); anyhow::bail!(concat!($id, ": ", $what, " — read not implemented yet")) }
            async fn list(&self, p: &VPath, c: &Caller) -> Result<Vec<DirEntry>> { let _ = (p, c); anyhow::bail!(concat!($id, ": ", $what, " — list not implemented yet")) }
            async fn write(&self, p: &VPath, data: Bytes, c: &Caller) -> Result<()> { let _ = (p, data, c); anyhow::bail!(concat!($id, ": ", $what, " — write not implemented yet")) }
            async fn mkdir(&self, p: &VPath, c: &Caller) -> Result<()> { let _ = (p, c); anyhow::bail!(concat!($id, ": ", $what, " — mkdir not implemented yet")) }
            async fn remove(&self, p: &VPath, recursive: bool, c: &Caller) -> Result<()> { let _ = (p, recursive, c); anyhow::bail!(concat!($id, ": ", $what, " — remove not implemented yet")) }
            async fn rename(&self, from: &VPath, to: &VPath, c: &Caller) -> Result<()> { let _ = (from, to, c); anyhow::bail!(concat!($id, ": ", $what, " — rename not implemented yet")) }
        }
    };
}

// S3-compatible (RustFS / R2 / Wasabi / SeaweedFS). list/read/write/mkdir(prefix)/remove; no in-place rename.
// TODO: `aws-sdk-s3` or the `object_store` crate; creds from the mount config or env.
stub_resource!("s3", S3Resource, "s3", Caps::full(), "S3-compatible (RustFS/R2/Wasabi/SeaweedFS)",
    fields { endpoint: String, bucket: String, key_prefix: String });

// GitHub: mount a repo's tree as files — read-only. `cat /github/owner/repo/README.md`.
// TODO: GitHub REST `git/trees` + `contents`; token via env (reuse extract4llm/github-extract).
stub_resource!("github", GitHubResource, "github", Caps::read_only(), "GitHub repo tree",
    fields { owner: String, repo: String, git_ref: String });

// Lakehouse: mount the Iceberg lakehouse via Spice. `/lake/<namespace>/<table>` — listing = catalog,
// `cat <table>.parquet` (or `… | jq …`) ⇒ a `SELECT * FROM <ns>.<table>` against Spice's `/v1/sql`.
// TODO: hit the Spice HTTP endpoint; forward the Caller to ferrousgate for tenant tables.
stub_resource!("lakehouse", LakehouseResource, "lakehouse", Caps::read_only(), "Iceberg lakehouse via Spice",
    fields { spice_url: String });

// Mem: mount the `mem` memory layer. `/mem/<scope>/facts`, `/mem/<scope>/episodes/<id>.json`.
// TODO: hit the mem-server HTTP API; Caller-scoped via ferrousgate.
stub_resource!("mem", MemResource, "mem", Caps::full(), "the mem memory layer",
    fields { mem_url: String });

// Ferrousgate: the MCP tool catalog as files — `/tools/<server>/<tool>`; write args (JSON) → read
// `result.json`. Lets an agent invoke any gated tool via plain file ops.
// TODO: speak MCP (`rmcp` client) through ferrousgate; the Caller is the user's token.
stub_resource!("ferrousgate", FerrousgateResource, "tools", Caps { read: true, write: true, list: true, mkdir: false, remove: false, rename: false }, "the ferrousgate MCP tool catalog",
    fields { gate_url: String });

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Workspace;
    use std::sync::Arc;

    #[tokio::test]
    async fn ram_tree_ops() {
        let r = Arc::new(RamResource::new());
        let ws = Workspace::new().mount("/", r);
        let c = Caller::default();
        // mkdir + write + list + read + remove
        ws.write(&VPath::new("/a/b/x.txt"), Bytes::from_static(b"hi")).await.expect("write");
        ws.write(&VPath::new("/a/b/y.txt"), Bytes::from_static(b"yo")).await.expect("write");
        ws.write(&VPath::new("/a/c.txt"), Bytes::from_static(b"c")).await.expect("write");
        let mut names: Vec<String> = ws.list(&VPath::new("/a")).await.expect("list").into_iter().map(|e| e.name).collect();
        names.sort();
        assert_eq!(names, vec!["b".to_owned(), "c.txt".to_owned()]); // `b` is a dir, `c.txt` a file
        assert_eq!(ws.read(&VPath::new("/a/b/x.txt")).await.expect("read"), Bytes::from_static(b"hi"));
        // bash: `cat /a/b/x.txt /a/b/y.txt`
        let out = ws.execute("cat /a/b/x.txt /a/b/y.txt").await.expect("exec");
        assert_eq!(out.stdout, Bytes::from_static(b"hiyo"));
        // bash: `ls /a` then a pipe + redirect
        let out = ws.execute("echo line1 | cat > /a/d.txt").await.expect("exec");
        assert_eq!(out.redirected_to, Some(VPath::new("/a/d.txt")));
        assert_eq!(ws.read(&VPath::new("/a/d.txt")).await.expect("read"), Bytes::from_static(b"line1\n"));
        // glob: `cat /a/b/*.txt | wc -l`
        let out = ws.execute("cat /a/b/*.txt | wc -l").await.expect("exec");
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "0"); // "hiyo" has no newline ⇒ 0 lines (str::lines)
        // recursive remove (no `rm` builtin yet — go through the resource directly)
        assert!(ws.list(&VPath::new("/a/b")).await.is_ok());
        let (res, rel) = ws.resolve(&VPath::new("/a/b")).expect("resolve");
        res.remove(&rel, true, &c).await.expect("remove");
        assert!(ws.list(&VPath::new("/a/b")).await.is_err());
        let _ = &c; // (Caller is used above)
    }
}
