//! The resource catalog — backends that present as a subtree.
//!
//! - [`RamResource`] (always available) — an in-memory tree; the per-agent-run scratch space and the
//!   test fixture. Mirrors Mirage's `RAMResource`.
//! - [`DiskResource`] (`disk` feature, default) — a real local directory, sandboxed to its root.
//! - feature-gated remote backends — `S3Resource` (`s3` — RustFS/R2/Wasabi/SeaweedFS),
//!   `GitHubResource` (`github` — mount a repo's tree), `LakehouseResource` (`lakehouse` — Iceberg via
//!   Spice; `cat /lake/ns/table.parquet | jq …` ⇒ a SQL query under the hood), `MemResource` (`mem` —
//!   the memory layer as files: `…/<tenant>/<kind>/<id>/{facts,episodes}/<id>.json`, read-only over
//!   `mem-server`'s `/list` + `/get`), `ArtifactsResource` (conduit` — the MCP tool catalog as
//!   files: write args, read results). Tenant-data resources forward the `Caller` to conduit
//!   (confused-deputy stop — query as the caller, not as the worker).
//! - feature-gated substrate-direct backends — [`SangdbResource`] (`sangdb` — the unified multi-store
//!   substrate, formerly `kleis`/`sangorm`; the agent's `cat /store/postgres://…/agent_sessions/<t>.json`
//!   is bytes from sangdb itself, no HTTP hop), [`SangdbCoreResource`] (`sangdb-core` — the chunk/object
//!   layer the canonical store is too thin to host: S3-compatible storage via `hashtrinity::sync::s3::S3`,
//!   native MQTT v3.1.1, read-only Garage `db.sqlite`).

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
        Self {
            nodes: tokio::sync::Mutex::new(m),
        }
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
    fn id(&self) -> &'static str {
        "ram"
    }
    fn caps(&self) -> Caps {
        Caps::full()
    }
    fn snapshotable(&self) -> bool {
        true
    }

    async fn stat(&self, path: &VPath, _c: &Caller) -> Result<Metadata> {
        let m = self.nodes.lock().await;
        match (path.is_root(), m.get(path)) {
            (true, _) | (_, Some(RamNode::Dir)) => Ok(Metadata {
                path: path.clone(),
                kind: FileKind::Dir,
                size: None,
                modified: None,
                content_type: None,
            }),
            (_, Some(RamNode::File(b))) => Ok(Metadata {
                path: path.clone(),
                kind: FileKind::File,
                size: Some(b.len() as u64),
                modified: None,
                content_type: None,
            }),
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
        let prefix = if path.is_root() {
            "/".to_owned()
        } else {
            format!("{}/", path.as_str())
        };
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
                        size: if let RamNode::File(b) = v {
                            Some(b.len() as u64)
                        } else {
                            None
                        },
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
                let children: Vec<VPath> = m
                    .keys()
                    .filter(|k| k.as_str().starts_with(&kid))
                    .cloned()
                    .collect();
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
                let new = if k == from {
                    to.clone()
                } else {
                    VPath::new(&format!(
                        "{}{}",
                        to.as_str(),
                        &k.as_str()[from.as_str().len()..]
                    ))
                };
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
        fn id(&self) -> &'static str {
            "disk"
        }
        fn caps(&self) -> Caps {
            Caps::full()
        }
        fn snapshotable(&self) -> bool {
            true
        }

        async fn stat(&self, p: &VPath, _c: &Caller) -> Result<Metadata> {
            let h = self.host(p);
            let meta = tokio::fs::metadata(&h).await?;
            let modified = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| format!("{}", d.as_secs())); // TODO: RFC-3339
            Ok(Metadata {
                path: p.clone(),
                kind: Self::kind_of(&meta),
                size: Some(meta.len()),
                modified,
                content_type: None,
            })
        }
        async fn read(&self, p: &VPath, _c: &Caller) -> Result<Bytes> {
            Ok(Bytes::from(tokio::fs::read(self.host(p)).await?))
        }
        async fn list(&self, p: &VPath, _c: &Caller) -> Result<Vec<DirEntry>> {
            let mut rd = tokio::fs::read_dir(self.host(p)).await?;
            let mut out = Vec::new();
            while let Some(e) = rd.next_entry().await? {
                let meta = e.metadata().await?;
                out.push(DirEntry {
                    name: e.file_name().to_string_lossy().into_owned(),
                    kind: Self::kind_of(&meta),
                    size: Some(meta.len()),
                });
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

// ── feature-gated remote-backend resources ──────────────────────────────────
// Each is its own module below (`s3`, `github`, `lakehouse`, `mem`, `artifacts`), feature-gated.
// They're all implemented now; any future stub should still forward the `Caller` to conduit.

// S3-compatible (RustFS / R2 / Wasabi / SeaweedFS / AWS). Real, behind the `s3` feature — built on
// `object_store`'s `AmazonS3`. `mkdir` is a no-op (S3 has no real directories — the prefix springs
// into existence on the first `put` under it); multi-object ("directory") rename is a TODO (only
// single-object rename works — that's still useful for `mv /s3/a.txt /s3/b.txt`).
#[cfg(feature = "s3")]
pub use s3::S3Resource;

#[cfg(feature = "s3")]
mod s3 {
    use super::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
    use anyhow::Context;
    use async_trait::async_trait;
    use bytes::Bytes;
    use futures::StreamExt;
    use object_store::{
        aws::{AmazonS3, AmazonS3Builder},
        path::Path as OsPath,
        ObjectStore, PutPayload,
    };

    /// An S3-compatible object store mounted as a subtree. Auth/endpoint via env (`AWS_ACCESS_KEY_ID`,
    /// `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_ENDPOINT_URL` / `AWS_ENDPOINT`, `AWS_ALLOW_HTTP`),
    /// optionally overridden by [`with_endpoint`]; paths under `key_prefix` are the resource's tree.
    pub struct S3Resource {
        store: AmazonS3,
        bucket: String,
        key_prefix: String,
    }

    impl S3Resource {
        /// Build from `bucket` + an optional `key_prefix`; creds/endpoint/region come from env.
        pub fn new(bucket: impl Into<String>, key_prefix: impl Into<String>) -> Result<Self> {
            let bucket = bucket.into();
            let key_prefix = key_prefix.into().trim_matches('/').to_owned();
            let mut b = AmazonS3Builder::from_env().with_bucket_name(&bucket);
            if let Ok(endpoint) =
                std::env::var("AWS_ENDPOINT_URL").or_else(|_| std::env::var("AWS_ENDPOINT"))
            {
                let allow_http =
                    endpoint.starts_with("http://") || std::env::var("AWS_ALLOW_HTTP").is_ok();
                b = b.with_endpoint(endpoint).with_allow_http(allow_http);
            }
            let store = b
                .build()
                .with_context(|| format!("building S3 client for bucket {bucket}"))?;
            Ok(Self {
                store,
                bucket,
                key_prefix,
            })
        }
        /// Build with an explicit `endpoint` (overrides env) + `bucket` + optional `key_prefix`.
        pub fn with_endpoint(
            endpoint: impl Into<String>,
            bucket: impl Into<String>,
            key_prefix: impl Into<String>,
        ) -> Result<Self> {
            let endpoint = endpoint.into();
            let bucket = bucket.into();
            let key_prefix = key_prefix.into().trim_matches('/').to_owned();
            let allow_http = endpoint.starts_with("http://");
            let store = AmazonS3Builder::from_env()
                .with_bucket_name(&bucket)
                .with_endpoint(&endpoint)
                .with_allow_http(allow_http)
                .build()
                .with_context(|| format!("building S3 client for {endpoint}/{bucket}"))?;
            Ok(Self {
                store,
                bucket,
                key_prefix,
            })
        }

        fn loc(&self, p: &VPath) -> OsPath {
            let rel = p.as_str().trim_start_matches('/');
            let full = if self.key_prefix.is_empty() {
                rel.to_owned()
            } else if rel.is_empty() {
                self.key_prefix.clone()
            } else {
                format!("{}/{}", self.key_prefix, rel)
            };
            OsPath::from(full)
        }

        fn last_segment(p: &OsPath) -> String {
            p.parts()
                .last()
                .map(|s| s.as_ref().to_owned())
                .unwrap_or_default()
        }
    }

    #[async_trait]
    impl Resource for S3Resource {
        fn id(&self) -> &'static str {
            "s3"
        }
        fn caps(&self) -> Caps {
            Caps::full()
        }

        async fn stat(&self, p: &VPath, _c: &Caller) -> Result<Metadata> {
            let loc = self.loc(p);
            match self.store.head(&loc).await {
                Ok(meta) => Ok(Metadata {
                    path: p.clone(),
                    kind: FileKind::File,
                    size: Some(meta.size as u64),
                    modified: Some(meta.last_modified.to_rfc3339()),
                    content_type: None,
                }),
                Err(object_store::Error::NotFound { .. }) => {
                    // Maybe it's a "directory" prefix — list with delimiter; if anything matches, treat as a dir.
                    let r = self
                        .store
                        .list_with_delimiter(Some(&loc))
                        .await
                        .with_context(|| format!("S3 list {} (probing as dir)", p.as_str()))?;
                    if r.objects.is_empty() && r.common_prefixes.is_empty() {
                        anyhow::bail!(
                            "{}: no such file or directory in s3://{}",
                            p.as_str(),
                            self.bucket
                        );
                    }
                    Ok(Metadata {
                        path: p.clone(),
                        kind: FileKind::Dir,
                        size: None,
                        modified: None,
                        content_type: None,
                    })
                }
                Err(e) => {
                    Err(anyhow::Error::from(e)).with_context(|| format!("S3 head {}", p.as_str()))
                }
            }
        }

        async fn read(&self, p: &VPath, _c: &Caller) -> Result<Bytes> {
            let loc = self.loc(p);
            let got = self
                .store
                .get(&loc)
                .await
                .with_context(|| format!("S3 get {}", p.as_str()))?;
            got.bytes()
                .await
                .with_context(|| format!("S3 read body {}", p.as_str()))
        }

        async fn list(&self, p: &VPath, _c: &Caller) -> Result<Vec<DirEntry>> {
            let prefix = self.loc(p);
            let r = self
                .store
                .list_with_delimiter(Some(&prefix))
                .await
                .with_context(|| format!("S3 list {}", p.as_str()))?;
            let mut out: Vec<DirEntry> =
                Vec::with_capacity(r.common_prefixes.len() + r.objects.len());
            for cp in r.common_prefixes {
                out.push(DirEntry {
                    name: Self::last_segment(&cp),
                    kind: FileKind::Dir,
                    size: None,
                });
            }
            for obj in r.objects {
                out.push(DirEntry {
                    name: Self::last_segment(&obj.location),
                    kind: FileKind::File,
                    size: Some(obj.size as u64),
                });
            }
            Ok(out)
        }

        async fn write(&self, p: &VPath, data: Bytes, _c: &Caller) -> Result<()> {
            let loc = self.loc(p);
            self.store
                .put(&loc, PutPayload::from(data))
                .await
                .with_context(|| format!("S3 put {}", p.as_str()))?;
            Ok(())
        }

        async fn mkdir(&self, _p: &VPath, _c: &Caller) -> Result<()> {
            // S3 has no real directories — a prefix springs into existence the first time you put an
            // object under it. Returning Ok matches the bash idiom (`mkdir -p`); the dir-as-stat probe
            // in `stat()` covers the read side.
            Ok(())
        }

        async fn remove(&self, p: &VPath, recursive: bool, _c: &Caller) -> Result<()> {
            let loc = self.loc(p);
            if recursive {
                // List everything under the prefix, delete each; also try to delete the exact key in
                // case it was a "directory marker" object. (NotFound on the exact key is fine.)
                let mut stream = self.store.list(Some(&loc));
                while let Some(item) = stream.next().await {
                    let meta = item.with_context(|| {
                        format!("S3 list during recursive remove {}", p.as_str())
                    })?;
                    self.store
                        .delete(&meta.location)
                        .await
                        .with_context(|| format!("S3 delete {}", meta.location))?;
                }
                let _ = self.store.delete(&loc).await;
                Ok(())
            } else {
                self.store
                    .delete(&loc)
                    .await
                    .with_context(|| format!("S3 delete {}", p.as_str()))?;
                Ok(())
            }
        }

        async fn rename(&self, from: &VPath, to: &VPath, _c: &Caller) -> Result<()> {
            // Single-object copy+delete. Multi-object (directory) rename is a TODO — would need to
            // list under `from`, compute the relative key per object, copy + delete each.
            let f = self.loc(from);
            let t = self.loc(to);
            self.store
                .copy(&f, &t)
                .await
                .with_context(|| format!("S3 copy {} -> {}", from.as_str(), to.as_str()))?;
            self.store
                .delete(&f)
                .await
                .with_context(|| format!("S3 delete after copy {}", from.as_str()))?;
            Ok(())
        }
    }
}

// GitHub: mount a repo's tree as files — read-only. `cat /github/owner/repo/README.md`. Real,
// behind the `github` feature — built on the GitHub REST `/repos/{owner}/{repo}/contents/{path}`
// endpoint (auto-handles file vs directory; `download_url` for raw bytes). Token via `GITHUB_TOKEN`
// in env (5000 req/hr vs 60 unauthenticated).
#[cfg(feature = "github")]
pub use github::GitHubResource;

#[cfg(feature = "github")]
mod github {
    use super::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
    use anyhow::Context;
    use async_trait::async_trait;
    use bytes::Bytes;
    use serde::Deserialize;

    const USER_AGENT: &str = "agentvfs/0.1 (+https://tasmanian.cloud)";

    /// Mount a GitHub repo's tree as files (read-only). `git_ref` may be empty (the repo's default
    /// branch), or a branch / tag / commit SHA.
    pub struct GitHubResource {
        http: transport::http_client::Client,
        owner: String,
        repo: String,
        git_ref: String,
        token: Option<String>,
    }

    impl GitHubResource {
        pub fn new(
            owner: impl Into<String>,
            repo: impl Into<String>,
            git_ref: impl Into<String>,
        ) -> Result<Self> {
            let http = transport::http_client::Client::new();
            Ok(Self {
                http,
                owner: owner.into(),
                repo: repo.into(),
                git_ref: git_ref.into(),
                token: std::env::var("GITHUB_TOKEN").ok().filter(|s| !s.is_empty()),
            })
        }

        fn contents_url(&self, p: &VPath) -> String {
            let rel = p.as_str().trim_start_matches('/');
            let path = encode_path(rel);
            let base = if path.is_empty() {
                format!(
                    "https://api.github.com/repos/{}/{}/contents",
                    self.owner, self.repo
                )
            } else {
                format!(
                    "https://api.github.com/repos/{}/{}/contents/{path}",
                    self.owner, self.repo
                )
            };
            if self.git_ref.is_empty() {
                base
            } else {
                format!("{base}?ref={}", urlencode(&self.git_ref))
            }
        }

        async fn fetch(&self, p: &VPath) -> Result<ContentsResp> {
            let url = self.contents_url(p);
            let mut req = self
                .http
                .get(&url)
                .header("accept", "application/vnd.github+json");
            if let Some(t) = &self.token {
                req = req.header("authorization", format!("Bearer {t}"));
            }
            let resp = req.send().await.with_context(|| format!("GET {url}"))?;
            let status = resp.status();
            if !status.is_success() {
                let raw = resp.stream_body();
                let body = String::from_utf8_lossy(&raw);
                anyhow::bail!("GitHub {} on {}: {}", status.as_u16(), p.as_str(), body.trim());
            }
            serde_json::from_slice::<ContentsResp>(&resp.stream_body())
                .with_context(|| format!("parsing JSON from {url}"))
        }
    }

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum ContentsResp {
        // Order matters for `#[serde(untagged)]` — try the array (directory listing) first; falls
        // through to `Single` (file metadata) when the response is an object.
        Many(Vec<Entry>),
        Single(Entry),
    }

    #[derive(Deserialize)]
    struct Entry {
        #[serde(default)]
        name: String,
        #[serde(rename = "type", default)]
        entry_type: String, // "file" | "dir" | "symlink" | "submodule"
        #[serde(default)]
        size: u64,
        #[serde(default)]
        download_url: Option<String>,
    }

    fn kind_from(t: &str) -> FileKind {
        match t {
            "dir" => FileKind::Dir,
            "file" | "symlink" => FileKind::File,
            _ => FileKind::Special,
        }
    }

    #[async_trait]
    impl Resource for GitHubResource {
        fn id(&self) -> &'static str {
            "github"
        }
        fn caps(&self) -> Caps {
            Caps::read_only()
        }

        async fn stat(&self, p: &VPath, _c: &Caller) -> Result<Metadata> {
            match self.fetch(p).await? {
                ContentsResp::Many(_) => Ok(Metadata {
                    path: p.clone(),
                    kind: FileKind::Dir,
                    size: None,
                    modified: None,
                    content_type: None,
                }),
                ContentsResp::Single(e) => Ok(Metadata {
                    path: p.clone(),
                    kind: kind_from(&e.entry_type),
                    size: Some(e.size),
                    modified: None,
                    content_type: None,
                }),
            }
        }

        async fn read(&self, p: &VPath, _c: &Caller) -> Result<Bytes> {
            match self.fetch(p).await? {
                ContentsResp::Many(_) => anyhow::bail!("{}: is a directory", p.as_str()),
                ContentsResp::Single(e) => {
                    if e.entry_type != "file" && e.entry_type != "symlink" {
                        anyhow::bail!("{}: not a regular file (type={})", p.as_str(), e.entry_type);
                    }
                    // Prefer the `download_url` (raw.githubusercontent.com) — works for any size,
                    // binary or text. (For files >1 MB the `contents` field is omitted anyway.)
                    let Some(url) = e.download_url else {
                        return Ok(Bytes::new());
                    };
                    let resp = self
                        .http
                        .get(&url)
                        .send()
                        .await
                        .with_context(|| format!("downloading {url}"))?;
                    if !resp.status().is_success() {
                        anyhow::bail!("downloading {url}: HTTP {}", resp.status().as_u16());
                    }
                    Ok(Bytes::from(resp.stream_body()))
                }
            }
        }

        async fn list(&self, p: &VPath, _c: &Caller) -> Result<Vec<DirEntry>> {
            match self.fetch(p).await? {
                ContentsResp::Single(_) => anyhow::bail!("{}: not a directory", p.as_str()),
                ContentsResp::Many(entries) => Ok(entries
                    .into_iter()
                    .map(|e| DirEntry {
                        name: e.name,
                        kind: kind_from(&e.entry_type),
                        size: Some(e.size),
                    })
                    .collect()),
            }
        }

        async fn write(&self, p: &VPath, _data: Bytes, _c: &Caller) -> Result<()> {
            anyhow::bail!(
                "{}: GitHub mount is read-only — push to GitHub via git, not via the VFS",
                p.as_str()
            )
        }
        async fn mkdir(&self, p: &VPath, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: GitHub mount is read-only", p.as_str())
        }
        async fn remove(&self, p: &VPath, _recursive: bool, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: GitHub mount is read-only", p.as_str())
        }
        async fn rename(&self, from: &VPath, _to: &VPath, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: GitHub mount is read-only", from.as_str())
        }
    }

    /// URL-encode each path segment, then rejoin with `/` — keeps the slash structure but escapes
    /// segment contents (spaces / `#` / `?` / weird chars).
    fn encode_path(rel: &str) -> String {
        rel.split('/').map(urlencode).collect::<Vec<_>>().join("/")
    }

    /// Minimal percent-encoding for path/query values (mirrors `ckan-harvest`'s / `arcgis-extract`'s).
    fn urlencode(s: &str) -> String {
        let mut out = String::with_capacity(s.len());
        for b in s.bytes() {
            match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    out.push(b as char)
                }
                _ => out.push_str(&format!("%{b:02X}")),
            }
        }
        out
    }
}

// Lakehouse: mount the Iceberg lakehouse via Spice. `/<namespace>/<table>` — listing = catalog,
// `cat /<ns>/<table>` ⇒ a `SELECT * FROM "<ns>"."<table>"` against Spice's `/v1/sql`, rendered as
// NDJSON bytes (one JSON row per line — `… | jq` works directly). Read-only; writes belong on the
// IcebergSink path (auspublic-core / extract4llm), not here. TODO: forward the Caller to conduit
// for tenant tables (currently uses a single static spice_url + no per-caller auth).
#[cfg(feature = "lakehouse")]
pub use lakehouse::LakehouseResource;

#[cfg(feature = "lakehouse")]
mod lakehouse {
    use super::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
    use anyhow::Context;
    use async_trait::async_trait;
    use bytes::Bytes;

    const USER_AGENT: &str = "agentvfs/0.1 (+https://tasmanian.cloud)";

    /// Mount the Iceberg lakehouse via Spice's HTTP `/v1/sql` endpoint. Tree shape:
    /// - `/` → list namespaces (via `information_schema.schemata`)
    /// - `/<ns>` → list tables in that namespace (via `information_schema.tables`)
    /// - `/<ns>/<table>` → the table contents, as NDJSON (one JSON row per line)
    ///
    /// Read-only for v1. `cat /<ns>/<table>` runs `SELECT * FROM "<ns>"."<table>"` and renders the
    /// rows — fine for catalogue + sample queries; large tables buffer the whole result in memory
    /// (a streaming variant + `WHERE`/`LIMIT` via filename query-args are a follow-up).
    pub struct LakehouseResource {
        http: transport::http_client::Client,
        spice_url: String,
    }

    impl LakehouseResource {
        pub fn new(spice_url: impl Into<String>) -> Result<Self> {
            let http = transport::http_client::Client::new();
            Ok(Self {
                http,
                spice_url: spice_url.into(),
            })
        }

        async fn sql(&self, query: &str, caller: &Caller) -> Result<serde_json::Value> {
            let url = format!("{}/v1/sql", self.spice_url.trim_end_matches('/'));
            let mut req = self
                .http
                .post(&url)
                .header("content-type", "text/plain")
                .body(query.as_bytes().to_vec());
            // Per-Caller authn: forward the user's bearer when Spice is fronted by conduit
            // (confused-deputy stop — without this, tenant tables would be readable as the worker).
            if let Some(t) = caller.token.as_deref().filter(|t| !t.is_empty()) {
                req = req.header("authorization", format!("Bearer {t}"));
            }
            let resp = req.send().await.with_context(|| format!("POST {url}"))?;
            let status = resp.status();
            if !status.is_success() {
                let raw = resp.stream_body();
                let body = String::from_utf8_lossy(&raw);
                anyhow::bail!("Spice /v1/sql returned {}: {}", status.as_u16(), body.trim());
            }
            serde_json::from_slice::<serde_json::Value>(&resp.stream_body())
                .with_context(|| format!("parsing JSON from {url}"))
        }
    }

    /// Pull rows out of a Spice `/v1/sql` response — bare array, or `{"rows"|"data": […]}` if a
    /// build wraps it.
    fn rows(v: &serde_json::Value) -> Vec<serde_json::Value> {
        v.as_array()
            .cloned()
            .or_else(|| v.get("rows").and_then(serde_json::Value::as_array).cloned())
            .or_else(|| v.get("data").and_then(serde_json::Value::as_array).cloned())
            .unwrap_or_default()
    }

    fn parts(p: &VPath) -> Vec<&str> {
        p.as_str()
            .trim_start_matches('/')
            .split('/')
            .filter(|s| !s.is_empty())
            .collect()
    }

    fn sql_escape(s: &str) -> String {
        s.replace('\'', "''")
    }

    #[async_trait]
    impl Resource for LakehouseResource {
        fn id(&self) -> &'static str {
            "lakehouse"
        }
        fn caps(&self) -> Caps {
            Caps::read_only()
        }

        async fn stat(&self, p: &VPath, c: &Caller) -> Result<Metadata> {
            match *parts(p).as_slice() {
                [] => Ok(Metadata {
                    path: p.clone(),
                    kind: FileKind::Dir,
                    size: None,
                    modified: None,
                    content_type: None,
                }),
                [ns] => {
                    let q = format!("SELECT 1 FROM information_schema.schemata WHERE schema_name = '{}' LIMIT 1", sql_escape(ns));
                    if rows(&self.sql(&q, c).await?).is_empty() {
                        anyhow::bail!("{}: no such namespace in the lakehouse", p.as_str());
                    }
                    Ok(Metadata {
                        path: p.clone(),
                        kind: FileKind::Dir,
                        size: None,
                        modified: None,
                        content_type: None,
                    })
                }
                [_, _] => Ok(Metadata {
                    path: p.clone(),
                    kind: FileKind::File,
                    size: None,
                    modified: None,
                    content_type: Some("application/x-ndjson".into()),
                }),
                _ => anyhow::bail!(
                    "{}: too many path segments (expected /<namespace>/<table>)",
                    p.as_str()
                ),
            }
        }

        async fn list(&self, p: &VPath, c: &Caller) -> Result<Vec<DirEntry>> {
            match *parts(p).as_slice() {
                [] => {
                    let q = "SELECT DISTINCT table_schema AS name FROM information_schema.tables WHERE table_schema NOT IN ('information_schema', 'pg_catalog')";
                    let v = self.sql(q, c).await?;
                    Ok(rows(&v)
                        .into_iter()
                        .filter_map(|r| {
                            r.get("name")
                                .and_then(serde_json::Value::as_str)
                                .map(|s| DirEntry {
                                    name: s.to_owned(),
                                    kind: FileKind::Dir,
                                    size: None,
                                })
                        })
                        .collect())
                }
                [ns] => {
                    let q = format!("SELECT table_name AS name FROM information_schema.tables WHERE table_schema = '{}'", sql_escape(ns));
                    let v = self.sql(&q, c).await?;
                    Ok(rows(&v)
                        .into_iter()
                        .filter_map(|r| {
                            r.get("name")
                                .and_then(serde_json::Value::as_str)
                                .map(|s| DirEntry {
                                    name: s.to_owned(),
                                    kind: FileKind::File,
                                    size: None,
                                })
                        })
                        .collect())
                }
                _ => anyhow::bail!(
                    "{}: not a directory (expected / or /<namespace>)",
                    p.as_str()
                ),
            }
        }

        async fn read(&self, p: &VPath, c: &Caller) -> Result<Bytes> {
            let ps = parts(p);
            let [ns, table] = ps.as_slice() else {
                anyhow::bail!(
                    "{}: not a regular file (expected /<namespace>/<table>)",
                    p.as_str()
                );
            };
            // Treat any extension as cosmetic — `arxiv`, `arxiv.parquet`, `arxiv.json` all SELECT * the same.
            let table_stem = table.rsplit_once('.').map_or(*table, |(stem, _)| stem);
            let q = format!(
                "SELECT * FROM \"{}\".\"{}\"",
                ns.replace('"', "\"\""),
                table_stem.replace('"', "\"\"")
            );
            let v = self.sql(&q, c).await?;
            let mut out = String::new();
            for row in rows(&v) {
                let line = serde_json::to_string(&row).unwrap_or_default();
                out.push_str(&line);
                out.push('\n');
            }
            Ok(Bytes::from(out))
        }

        async fn write(&self, p: &VPath, _data: Bytes, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: lakehouse mount is read-only — write via IcebergSink / extract4llm, not via the VFS", p.as_str())
        }
        async fn mkdir(&self, p: &VPath, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: lakehouse mount is read-only", p.as_str())
        }
        async fn remove(&self, p: &VPath, _recursive: bool, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: lakehouse mount is read-only", p.as_str())
        }
        async fn rename(&self, from: &VPath, _to: &VPath, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: lakehouse mount is read-only", from.as_str())
        }
    }
}

// Mem: mount the `mem` memory layer as files — read-only browse over mem-server's HTTP API.
#[cfg(feature = "mem")]
pub use mem::MemResource;

#[cfg(feature = "mem")]
mod mem {
    use super::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
    use anyhow::Context;
    use async_trait::async_trait;
    use bytes::Bytes;
    use serde::{Deserialize, Serialize};

    const USER_AGENT: &str = "agentvfs/0.1 (+https://tasmanian.cloud)";
    /// Cap on items pulled per `list` / per episode-file `read` scan.
    const LIST_LIMIT: usize = 1000;

    /// Mount the `mem` memory layer (`mem-server`'s HTTP API) as a subtree. Path = scope + tier:
    /// - `/`, `/<tenant>`, `/<tenant>/<kind>` — directories, but *not enumerable* (mem has no
    ///   "list scopes" API — you address a full scope by path).
    /// - `/<tenant>/<kind>/<id>` — a memory scope; `ls` shows `facts/` and `episodes/`.
    /// - `/<tenant>/<kind>/<id>/facts/` — one `<fact-uuid>.json` per live fact (via `POST /list`).
    /// - `/<tenant>/<kind>/<id>/facts/<uuid>.json` — that fact's `MemoryItem` JSON (via `POST /get`).
    /// - `/<tenant>/<kind>/<id>/episodes/` — one `<episode-uuid>.json` per recent episode.
    /// - `/<tenant>/<kind>/<id>/episodes/<uuid>.json` — that episode's `MemoryItem` JSON (found by
    ///   scanning the recent-episodes list — there's no per-episode `get` endpoint yet).
    ///
    /// Read-only: writing memory is `mem-server`'s `POST /write` (LLM extraction + bi-temporal
    /// resolution), not a file write. The `Caller`'s `token` is forwarded as `Authorization: Bearer`
    /// — confused-deputy stop: when mem-server is fronted by conduit, that's the per-caller authz.
    pub struct MemResource {
        http: transport::http_client::Client,
        mem_url: String,
    }

    // ── the bits of mem-server's wire types we need (kept local — agentvfs and mem are separate repos) ──
    #[derive(Serialize)]
    struct Scope<'a> {
        tenant: &'a str,
        kind: &'a str,
        id: &'a str,
    }
    #[derive(Serialize)]
    struct ListReq<'a> {
        scope: Scope<'a>,
        tiers: &'a [&'a str],
        limit: usize,
    }
    #[derive(Serialize)]
    struct GetReq<'a> {
        scope: Scope<'a>,
        fact_id: &'a str,
    }
    #[derive(Deserialize)]
    struct ListResp {
        #[serde(default)]
        items: Vec<serde_json::Value>,
    }
    #[derive(Deserialize)]
    struct GetResp {
        #[serde(default)]
        item: Option<serde_json::Value>,
    }

    impl MemResource {
        pub fn new(mem_url: impl Into<String>) -> Self {
            // Builder is infallible here (no custom TLS roots etc.); fall back to the default client.
            let http = transport::http_client::Client::new();
            Self {
                http,
                mem_url: mem_url.into(),
            }
        }

        async fn post_json<B: Serialize, R: serde::de::DeserializeOwned>(
            &self,
            path: &str,
            body: &B,
            caller: &Caller,
        ) -> Result<R> {
            let url = format!(
                "{}/{}",
                self.mem_url.trim_end_matches('/'),
                path.trim_start_matches('/')
            );
            let payload = serde_json::to_vec(body)
                .with_context(|| format!("serializing mem-server request for {url}"))?;
            let mut req = self
                .http
                .post(&url)
                .header("content-type", "application/json")
                .body(payload);
            if let Some(t) = caller.token.as_deref().filter(|t| !t.is_empty()) {
                req = req.header("authorization", format!("Bearer {t}"));
            }
            let resp = req.send().await.with_context(|| format!("POST {url}"))?;
            let status = resp.status();
            if !status.is_success() {
                let raw = resp.stream_body();
                let body = String::from_utf8_lossy(&raw);
                anyhow::bail!("mem-server {url} returned {}: {}", status.as_u16(), body.trim());
            }
            serde_json::from_slice::<R>(&resp.stream_body())
                .with_context(|| format!("parsing JSON from {url}"))
        }

        async fn list_items(
            &self,
            scope: Scope<'_>,
            tier: &str,
            caller: &Caller,
        ) -> Result<Vec<serde_json::Value>> {
            let resp: ListResp = self
                .post_json(
                    "list",
                    &ListReq {
                        scope,
                        tiers: &[tier],
                        limit: LIST_LIMIT,
                    },
                    caller,
                )
                .await?;
            Ok(resp.items)
        }
    }

    /// `MemoryItem.ref_id` (a UUID string), if present.
    fn item_ref_id(item: &serde_json::Value) -> Option<&str> {
        item.get("ref_id").and_then(serde_json::Value::as_str)
    }

    fn parts(p: &VPath) -> Vec<&str> {
        p.as_str()
            .trim_start_matches('/')
            .split('/')
            .filter(|s| !s.is_empty())
            .collect()
    }

    /// Strip a trailing `.json` (or any extension) from a leaf filename → the bare id.
    fn id_of(fname: &str) -> &str {
        fname.rsplit_once('.').map_or(fname, |(stem, _)| stem)
    }

    fn dir(p: &VPath) -> Metadata {
        Metadata {
            path: p.clone(),
            kind: FileKind::Dir,
            size: None,
            modified: None,
            content_type: None,
        }
    }
    fn json_file(p: &VPath) -> Metadata {
        Metadata {
            path: p.clone(),
            kind: FileKind::File,
            size: None,
            modified: None,
            content_type: Some("application/json".into()),
        }
    }
    fn pretty(v: &serde_json::Value) -> Bytes {
        let mut s = serde_json::to_string_pretty(v).unwrap_or_else(|_| v.to_string());
        s.push('\n');
        Bytes::from(s)
    }

    const READONLY: &str = "mem mount is read-only — write memory via mem-server's POST /write (LLM extraction + bi-temporal resolution), not the VFS";

    #[async_trait]
    impl Resource for MemResource {
        fn id(&self) -> &'static str {
            "mem"
        }
        fn caps(&self) -> Caps {
            Caps::read_only()
        }

        async fn stat(&self, p: &VPath, _c: &Caller) -> Result<Metadata> {
            match *parts(p).as_slice() {
                [] | [_] | [_, _] | [_, _, _] | [_, _, _, "facts" | "episodes"] => Ok(dir(p)),
                [_, _, _, "facts" | "episodes", _] => Ok(json_file(p)),
                [_, _, _, other] => anyhow::bail!("{}: no such subdir `{other}` — expected `facts/` or `episodes/`", p.as_str()),
                _ => anyhow::bail!("{}: too many path segments (expected /<tenant>/<kind>/<id>/{{facts,episodes}}[/<id>.json])", p.as_str()),
            }
        }

        async fn list(&self, p: &VPath, c: &Caller) -> Result<Vec<DirEntry>> {
            match *parts(p).as_slice() {
                [tenant, kind, id, tier @ ("facts" | "episodes")] => {
                    let api_tier = if tier == "facts" { "semantic" } else { "episodic" };
                    let items = self.list_items(Scope { tenant, kind, id }, api_tier, c).await?;
                    Ok(items
                        .iter()
                        .filter_map(|it| {
                            let rid = item_ref_id(it)?;
                            let size = it.get("text").and_then(serde_json::Value::as_str).map(|t| t.len() as u64);
                            Some(DirEntry { name: format!("{rid}.json"), kind: FileKind::File, size })
                        })
                        .collect())
                }
                [_, _, _] => Ok(vec![
                    DirEntry { name: "facts".to_owned(), kind: FileKind::Dir, size: None },
                    DirEntry { name: "episodes".to_owned(), kind: FileKind::Dir, size: None },
                ]),
                [_, _, _, other] => anyhow::bail!("{}: no such subdir `{other}` — expected `facts/` or `episodes/`", p.as_str()),
                [] | [_] | [_, _] => anyhow::bail!(
                    "{}: not enumerable — mem has no scope index; address a full scope: /<tenant>/<kind>/<id>/{{facts,episodes}}",
                    p.as_str()
                ),
                _ => anyhow::bail!("{}: not a directory", p.as_str()),
            }
        }

        async fn read(&self, p: &VPath, c: &Caller) -> Result<Bytes> {
            match *parts(p).as_slice() {
                [tenant, kind, id, "facts", fname] => {
                    let resp: GetResp = self
                        .post_json("get", &GetReq { scope: Scope { tenant, kind, id }, fact_id: id_of(fname) }, c)
                        .await?;
                    match resp.item {
                        Some(v) => Ok(pretty(&v)),
                        None => anyhow::bail!("{}: no such fact under that scope", p.as_str()),
                    }
                }
                [tenant, kind, id, "episodes", fname] => {
                    let want = id_of(fname);
                    let items = self.list_items(Scope { tenant, kind, id }, "episodic", c).await?;
                    match items.into_iter().find(|it| item_ref_id(it) == Some(want)) {
                        Some(v) => Ok(pretty(&v)),
                        None => anyhow::bail!("{}: no such episode in the recent window (or it aged out)", p.as_str()),
                    }
                }
                [_, _, _, "facts" | "episodes"] | [] | [_] | [_, _] | [_, _, _] => {
                    anyhow::bail!("{}: is a directory", p.as_str())
                }
                _ => anyhow::bail!("{}: not a regular file (expected /<tenant>/<kind>/<id>/{{facts,episodes}}/<id>.json)", p.as_str()),
            }
        }

        async fn write(&self, p: &VPath, _data: Bytes, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: {READONLY}", p.as_str())
        }
        async fn mkdir(&self, p: &VPath, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: {READONLY}", p.as_str())
        }
        async fn remove(&self, p: &VPath, _recursive: bool, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: {READONLY} (forget via POST /forget)", p.as_str())
        }
        async fn rename(&self, from: &VPath, _to: &VPath, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: {READONLY}", from.as_str())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::{id_of, parts, VPath};

        #[test]
        fn id_strips_extension() {
            assert_eq!(id_of("a1b2.json"), "a1b2");
            assert_eq!(id_of("no-ext"), "no-ext");
            assert_eq!(id_of("a.b.json"), "a.b");
        }

        #[test]
        fn parts_splits_and_trims() {
            let p = VPath::new("/t/user:u1/u1/facts/abc.json");
            assert_eq!(parts(&p), vec!["t", "user:u1", "u1", "facts", "abc.json"]);
            assert!(parts(&VPath::new("/")).is_empty());
        }
    }
}

// Artifacts: mount conduit's Plannotator-compatible artifact server as files.
// Read-mostly browse + staged publish over the catalog server's /v1/artifacts/* HTTP API.
// Path tree (read):
//   /capabilities                     — server capabilities JSON
//   /projects                         — one dir per project
//   /projects/<id>                    — project JSON
//   /projects/<id>/artifacts          — artifact list for the project
//   /artifacts/<id>                   — artifact JSON metadata
//   /artifacts/<id>/raw               — entry content (raw bytes)
//   /artifacts/<id>/versions          — version list JSON
// Path tree (write, the Plannotator staged-upload idiom):
//   write /uploads/<upload_id>/bytes/<index>  — stage one file (raw bytes; base64-wrapped here)
//   write /uploads/<upload_id>/commit         — commit the upload (body = the commit JSON)
//   write /uploads/new                        — create a staged upload (body = create-upload JSON);
//                                               the reply JSON is returned on read of the same path
// The Caller's token (e.g. $CONDUIT_SERVICE_TOKEN) is forwarded as `Authorization: Bearer`.
#[cfg(feature = "artifacts")]
pub use artifacts::ArtifactsResource;

#[cfg(feature = "artifacts")]
mod artifacts {
    use super::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
    use anyhow::Context;
    use async_trait::async_trait;
    use bytes::Bytes;
    use serde_json::Value;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    /// Disk-backed staging dir for the create-upload reply — each `agentvfs run` is a
    /// separate process, so the write→read idiom needs a shared, process-crossing store.
    /// Keyed by a hash of the VPath; lives under $TMPDIR/agentvfs-artifacts/.
    fn staging_path(key: &VPath) -> std::path::PathBuf {
        let digest = sha256_hex_str(key.as_str());
        std::env::temp_dir()
            .join("agentvfs-artifacts")
            .join(format!("{}.json", &digest[..16]))
    }

    fn sha256_hex_str(input: &str) -> String {
        // FNV-1a is enough for a temp-file key (collision-safe for a workflow, not crypto).
        let mut h: u64 = 0xcbf29ce484222325;
        for b in input.as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        format!("{h:016x}")
    }

    type HttpResult = std::result::Result<transport::http_types::Response, anyhow::Error>;

    fn http() -> &'static transport::http_client::Client {
        static C: std::sync::OnceLock<transport::http_client::Client> = std::sync::OnceLock::new();
        C.get_or_init(transport::http_client::Client::new)
    }

    /// Base URL of the conduit catalog server (e.g. `http://127.0.0.1:8181`).
    /// Bearer token (`CONDUIT_SERVICE_TOKEN`) is forwarded on every request.
    pub struct ArtifactsResource {
        base: String,
        token: String,
        /// Short-TTL cache of JSON GETs: VPath -> (value, fetched_at).
        cache: Arc<Mutex<BTreeMap<VPath, (Value, std::time::Instant)>>>,
        ttl: std::time::Duration,
    }

    impl ArtifactsResource {
        /// Connect to `base` (e.g. `http://127.0.0.1:8181`) with bearer `token`.
        pub fn new(base: impl Into<String>, token: impl Into<String>) -> Self {
            Self {
                base: base.into().trim_end_matches('/').to_string(),
                token: token.into(),
                cache: Arc::new(Mutex::new(BTreeMap::new())),
                ttl: std::time::Duration::from_secs(30),
            }
        }

        fn url(&self, path: &str) -> String {
            format!("{}{}", self.base, path)
        }

        async fn send(&self, req: transport::http_client::RequestBuilder, what: &str) -> HttpResult {
            let resp = req
                .send()
                .await
                .with_context(|| format!("artifacts {what} request failed"))?;
            let status = resp.status();
            if !status.is_success() {
                let body = String::from_utf8_lossy(&resp.stream_body()).to_string();
                anyhow::bail!("artifacts {what} returned {}: {}", status.as_u16(), body.trim());
            }
            Ok(resp)
        }

        async fn get_json(&self, path: &str) -> Result<Value> {
            let url = self.url(path);
            let req = http().get(&url).header(
                "authorization",
                format!("Bearer {}", self.token),
            );
            let resp = self.send(req, &format!("GET {path}")).await?;
            serde_json::from_slice(&resp.stream_body())
                .with_context(|| format!("artifacts parse GET {path}"))
        }

        async fn get_raw(&self, path: &str) -> Result<Bytes> {
            let url = self.url(path);
            let req = http().get(&url).header(
                "authorization",
                format!("Bearer {}", self.token),
            );
            let resp = self.send(req, &format!("GET {path}")).await?;
            Ok(Bytes::from(resp.stream_body()))
        }

        async fn post_json(&self, path: &str, body: &Value) -> Result<Value> {
            let url = self.url(path);
            let payload = serde_json::to_vec(body).context("artifacts serialize body")?;
            let req = http()
                .post(&url)
                .header("authorization", format!("Bearer {}", self.token))
                .header("content-type", "application/json")
                .body(payload);
            let resp = self.send(req, &format!("POST {path}")).await?;
            serde_json::from_slice(&resp.stream_body())
                .with_context(|| format!("artifacts parse POST {path}"))
        }

        async fn cached_get(&self, key: VPath, path: &str) -> Result<Value> {
            {
                let cache = self.cache.lock().await;
                if let Some((v, ts)) = cache.get(&key) {
                    if ts.elapsed() < self.ttl {
                        return Ok(v.clone());
                    }
                }
            }
            let v = self.get_json(path).await?;
            let mut cache = self.cache.lock().await;
            cache.insert(key, (v.clone(), std::time::Instant::now()));
            Ok(v)
        }

        async fn cached_list_projects(&self, key: VPath) -> Result<Vec<DirEntry>> {
            let v = self.cached_get(key, "/v1/artifacts/projects").await?;
            Ok(Self::project_dirs(&v))
        }

        fn project_dirs(v: &Value) -> Vec<DirEntry> {
            v.get("projects")
                .and_then(Value::as_array)
                .map(|projects| {
                    projects
                        .iter()
                        .filter_map(|p| p.get("id").and_then(Value::as_str))
                        .map(|id| DirEntry { name: id.to_string(), kind: FileKind::Dir, size: None })
                        .collect()
                })
                .unwrap_or_default()
        }
    }

    /// Parse `/artifacts/<id>[/<sub>]` -> (id, Option<sub>).
    fn artifact_parts<'a>(p: &'a str) -> Option<(&'a str, Option<&'a str>)> {
        let rest = p.strip_prefix("/artifacts/")?;
        match rest.split_once('/') {
            Some((id, sub)) if !id.is_empty() && !sub.is_empty() => Some((id, Some(sub))),
            Some(_) => None,
            None if !rest.is_empty() => Some((rest, None)),
            _ => None,
        }
    }

    #[async_trait]
    impl Resource for ArtifactsResource {
        fn id(&self) -> &'static str {
            "artifacts"
        }
        fn caps(&self) -> Caps {
            Caps {
                read: true,
                write: true,
                list: true,
                mkdir: false,
                remove: false,
                rename: false,
            }
        }
        fn snapshotable(&self) -> bool {
            false
        }

        async fn list(&self, path: &VPath, _c: &Caller) -> Result<Vec<DirEntry>> {
            let p = path.as_str();
            if path.is_root() {
                return Ok(vec![
                    DirEntry { name: "capabilities".into(), kind: FileKind::File, size: None },
                    DirEntry { name: "artifacts".into(), kind: FileKind::Dir, size: None },
                    DirEntry { name: "projects".into(), kind: FileKind::Dir, size: None },
                    DirEntry { name: "uploads".into(), kind: FileKind::Dir, size: None },
                ]);
            }
            if p == "/projects" {
                return self.cached_list_projects(path.clone()).await;
            }
            if let Some(rest) = p.strip_prefix("/projects/") {
                let (id, sub) = match rest.split_once('/') {
                    Some((id, sub)) => (id, Some(sub)),
                    None => (rest, None),
                };
                return match sub {
                    None => Ok(vec![DirEntry {
                        name: "artifacts".into(),
                        kind: FileKind::Dir,
                        size: None,
                    }]),
                    Some("artifacts") => {
                        let v = self
                            .cached_get(path.clone(), &format!("/v1/artifacts/projects/{id}/artifacts"))
                            .await?;
                        let arts = v
                            .get("artifacts")
                            .and_then(Value::as_array)
                            .cloned()
                            .unwrap_or_default();
                        Ok(arts
                            .into_iter()
                            .filter_map(|a| {
                                let id = a.get("id").and_then(Value::as_str)?.to_string();
                                let name = if id.ends_with(".json") { id } else { format!("{id}.json") };
                                Some(DirEntry { name, kind: FileKind::File, size: None })
                            })
                            .collect())
                    }
                    Some(_) => Ok(Vec::new()),
                };
            }
            if p == "/artifacts" {
                // Same listing as /projects (every artifact lives in a project).
                return self.cached_list_projects(path.clone()).await;
            }
            if let Some((id, sub)) = artifact_parts(p) {
                return match sub {
                    None => Ok(vec![
                        DirEntry { name: "raw".into(), kind: FileKind::File, size: None },
                        DirEntry { name: "versions".into(), kind: FileKind::File, size: None },
                    ]),
                    Some(s) if s == "raw" || s == "versions" => {
                        Ok(vec![]) // leaf files
                    }
                    Some(_) => Ok(Vec::new()),
                }
                .map(|_| {
                    if sub.is_none() {
                        vec![
                            DirEntry { name: "raw".into(), kind: FileKind::File, size: None },
                            DirEntry { name: "versions".into(), kind: FileKind::File, size: None },
                        ]
                    } else {
                        Vec::new()
                    }
                });
            }
            Ok(Vec::new())
        }

        async fn stat(&self, path: &VPath, _c: &Caller) -> Result<Metadata> {
            let p = path.as_str();
            let file = |ct: &str| Metadata {
                path: path.clone(),
                kind: FileKind::File,
                size: None,
                modified: None,
                content_type: Some(ct.into()),
            };
            let dir = || Metadata {
                path: path.clone(),
                kind: FileKind::Dir,
                size: None,
                modified: None,
                content_type: None,
            };
            if p == "/capabilities" {
                return Ok(file("application/json"));
            }
            if let Some((id, sub)) = artifact_parts(p) {
                return Ok(match sub {
                    None => file("application/json"),
                    Some("raw") => file("application/octet-stream"),
                    Some("versions") => file("application/json"),
                    Some(_) => return Ok(dir()),
                });
            }
            Ok(dir())
        }

        async fn read(&self, path: &VPath, _c: &Caller) -> Result<Bytes> {
            let p = path.as_str();
            let json_bytes = |v: &Value| {
                Bytes::from(serde_json::to_vec_pretty(v).unwrap_or_default())
            };
            if p == "/capabilities" {
                let v = self.get_json("/v1/artifacts/capabilities").await?;
                return Ok(json_bytes(&v));
            }
            if p == "/projects" || p == "/artifacts" {
                let v = self.get_json("/v1/artifacts/projects").await?;
                return Ok(json_bytes(&v));
            }
            if let Some(rest) = p.strip_prefix("/projects/") {
                let (id, sub) = rest.split_once('/').unwrap_or((rest, ""));
                if sub.is_empty() {
                    let v = self
                        .cached_get(path.clone(), &format!("/v1/artifacts/projects/{id}"))
                        .await?;
                    return Ok(json_bytes(&v));
                }
                if sub == "artifacts" {
                    let v = self
                        .cached_get(path.clone(), &format!("/v1/artifacts/projects/{id}/artifacts"))
                        .await?;
                    return Ok(json_bytes(&v));
                }
            }
            if let Some((id, sub)) = artifact_parts(p) {
                return match sub {
                    None => {
                        let v = self
                            .cached_get(path.clone(), &format!("/v1/artifacts/{id}"))
                            .await?;
                        Ok(json_bytes(&v))
                    }
                    Some("raw") => self.get_raw(&format!("/v1/artifacts/{id}/raw")).await,
                    Some("versions") => {
                        let v = self
                            .cached_get(path.clone(), &format!("/v1/artifacts/{id}/versions"))
                            .await?;
                        Ok(json_bytes(&v))
                    }
                    Some(_) => Ok(Bytes::new()),
                };
            }
            if let Some(rest) = p.strip_prefix("/uploads/") {
                let (id, sub) = rest.split_once('/').unwrap_or((rest, ""));
                if sub.is_empty() {
                    if id == "new" {
                        // The create-upload reply persisted by write(/uploads/new) —
                        // disk-backed because write and read are usually different processes.
                        let sp = staging_path(path);
                        let raw = std::fs::read(&sp).map_err(|_| {
                            anyhow::anyhow!("no staged upload here yet — write the create-upload JSON to /uploads/new first")
                        })?;
                        let v: Value = serde_json::from_slice(&raw).context("parse staged-upload reply")?;
                        return Ok(json_bytes(&v));
                    }
                    anyhow::bail!("unknown staged upload `{id}` — ids come from the create-upload reply");
                }
            }
            Ok(Bytes::new())
        }

        async fn write(&self, path: &VPath, data: Bytes, _c: &Caller) -> Result<()> {
            let p = path.as_str();
            // write /uploads/new — body is the create-upload JSON; reply JSON is cached so a
            // subsequent read of the same path returns the staged upload (with its id + URLs).
            if p == "/uploads/new" {
                let body: Value = serde_json::from_slice(&data).context("parse create-upload JSON")?;
                let v = self.post_json("/v1/artifacts/uploads", &body).await?;
                // Persist the reply so the read half of the write→read idiom can happen in a
                // different process (each `agentvfs run` is a fresh process).
                let sp = staging_path(path);
                if let Some(parent) = sp.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                std::fs::write(&sp, serde_json::to_vec_pretty(&v).unwrap_or_default())
                    .context("persist staged-upload reply")?;
                let mut cache = self.cache.lock().await;
                cache.insert(path.clone(), (v, std::time::Instant::now()));
                return Ok(());
            }
            if let Some(rest) = p.strip_prefix("/uploads/") {
                let (id, sub) = rest
                    .split_once('/')
                    .context("expected /uploads/<id>/bytes/<index> or /uploads/<id>/commit")?;
                if let Some(index) = sub.strip_prefix("bytes/") {
                    let index: usize = index.parse().context("bad bytes index")?;
                    let mut body = BTreeMap::new();
                    body.insert(
                        "data",
                        base64_encode(&data),
                    );
                    let json = serde_json::json!({ "data": body.remove("data") });
                    self.post_json(&format!("/v1/artifacts/uploads/{id}/bytes/{index}"), &json)
                        .await?;
                    return Ok(());
                }
                if sub == "commit" {
                    let body: Value = serde_json::from_slice(&data)
                        .with_context(|| "parse commit JSON (expected {uploadId: ...} or full commit spec)".to_string())
                        .unwrap_or(serde_json::json!({ "uploadId": id }));
                    self.post_json(&format!("/v1/artifacts/uploads/{id}/commit"), &body)
                        .await?;
                    return Ok(());
                }
            }
            anyhow::bail!("artifacts: read-only path `{p}` — writes belong under /uploads/")
        }

        async fn mkdir(&self, _path: &VPath, _c: &Caller) -> Result<()> {
            anyhow::bail!("artifacts: mkdir is not supported")
        }

        async fn remove(&self, _path: &VPath, _recursive: bool, _c: &Caller) -> Result<()> {
            anyhow::bail!("artifacts: remove is not supported")
        }

        async fn rename(&self, _from: &VPath, _to: &VPath, _c: &Caller) -> Result<()> {
            anyhow::bail!("artifacts: rename is not supported")
        }
    }

    /// Minimal RFC 4648 base64 (standard alphabet, padded) — no external dep, small inputs.
    fn base64_encode(data: &[u8]) -> String {
        const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
        for chunk in data.chunks(3) {
            let b = [
                chunk[0],
                chunk.get(1).copied().unwrap_or(0),
                chunk.get(2).copied().unwrap_or(0),
            ];
            let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | (b[2] as u32);
            out.push(ALPHABET[(n >> 18) as usize & 63] as char);
            out.push(ALPHABET[(n >> 12) as usize & 63] as char);
            out.push(if chunk.len() > 1 { ALPHABET[(n >> 6) as usize & 63] as char } else { '=' });
            out.push(if chunk.len() > 2 { ALPHABET[n as usize & 63] as char } else { '=' });
        }
        out
    }
}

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
        ws.write(&VPath::new("/a/b/x.txt"), Bytes::from_static(b"hi"))
            .await
            .expect("write");
        ws.write(&VPath::new("/a/b/y.txt"), Bytes::from_static(b"yo"))
            .await
            .expect("write");
        ws.write(&VPath::new("/a/c.txt"), Bytes::from_static(b"c"))
            .await
            .expect("write");
        let mut names: Vec<String> = ws
            .list(&VPath::new("/a"))
            .await
            .expect("list")
            .into_iter()
            .map(|e| e.name)
            .collect();
        names.sort();
        assert_eq!(names, vec!["b".to_owned(), "c.txt".to_owned()]); // `b` is a dir, `c.txt` a file
        assert_eq!(
            ws.read(&VPath::new("/a/b/x.txt")).await.expect("read"),
            Bytes::from_static(b"hi")
        );
        // bash: `cat /a/b/x.txt /a/b/y.txt`
        let out = ws.execute("cat /a/b/x.txt /a/b/y.txt").await.expect("exec");
        assert_eq!(out.stdout, Bytes::from_static(b"hiyo"));
        // bash: `ls /a` then a pipe + redirect
        let out = ws
            .execute("echo line1 | cat > /a/d.txt")
            .await
            .expect("exec");
        assert_eq!(out.redirected_to, Some(VPath::new("/a/d.txt")));
        assert_eq!(
            ws.read(&VPath::new("/a/d.txt")).await.expect("read"),
            Bytes::from_static(b"line1\n")
        );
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

#[cfg(feature = "sangdb")]
mod sangdb_resource;
#[cfg(feature = "sangdb")]
pub use sangdb_resource::{SangdbResource, sangdb_store};

#[cfg(feature = "sangdb")]
mod sangdb_core_resource;
#[cfg(feature = "sangdb")]
pub use sangdb_core_resource::{SangdbCoreResource, chunk_store as sangdb_chunk_store};
