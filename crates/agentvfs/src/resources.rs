//! The resource catalog — backends that present as a subtree.
//!
//! - [`RamResource`] (always available) — an in-memory tree; the per-agent-run scratch space and the
//!   test fixture. Mirrors Mirage's `RAMResource`.
//! - [`DiskResource`] (`disk` feature, default) — a real local directory, sandboxed to its root.
//! - feature-gated remote backends — `S3Resource` (`s3` — RustFS/R2/Wasabi/SeaweedFS),
//!   `GitHubResource` (`github` — mount a repo's tree), `LakehouseResource` (`lakehouse` — Iceberg via
//!   Spice; `cat /lake/ns/table.parquet | jq …` ⇒ a SQL query under the hood), `MemResource` (`mem` —
//!   the memory layer as files: `…/<tenant>/<kind>/<id>/{facts,episodes}/<id>.json`, read-only over
//!   `mem-server`'s `/list` + `/get`), `FerrousgateResource` (`ferrousgate` — the MCP tool catalog as
//!   files: write args, read results). Tenant-data resources forward the `Caller` to ferrousgate
//!   (confused-deputy stop — query as the caller, not as the worker).
//! - feature-gated substrate-direct backends — [`IotadbResource`] (`iotadb` — the unified multi-store
//!   substrate, formerly `kleis`/`sangorm`; the agent's `cat /store/postgres://…/agent_sessions/<t>.json`
//!   is bytes from iotadb itself, no HTTP hop), [`IotadbCoreResource`] (`iotadb-core` — the chunk/object
//!   layer the canonical store is too thin to host: S3-compatible storage via `transport::sync::s3::S3`,
//!   native MQTT v3.1.1, read-only Garage `db.sqlite`).

use crate::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
use async_trait::async_trait;
use bytes::Bytes;
use std::collections::BTreeMap;

pub mod call_results;

#[cfg(feature = "local_sessions")]
mod local_sessions;
#[cfg(feature = "local_sessions")]
pub use local_sessions::{ClaudeResource, CodexResource, PiResource};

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

    async fn capture_logical(
        &self,
        exclude: &[VPath],
        _caller: &Caller,
    ) -> Result<crate::history::LogicalTree> {
        let nodes = self.nodes.lock().await;
        Ok(nodes
            .iter()
            .filter(|(p, _)| !crate::history::excluded(p, exclude))
            .map(|(p, n)| {
                (
                    p.clone(),
                    match n {
                        RamNode::Dir => None,
                        RamNode::File(b) => Some(b.to_vec()),
                    },
                )
            })
            .collect())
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
    async fn read_page(
        &self,
        path: &VPath,
        caller: &Caller,
        offset: u64,
        limit: usize,
    ) -> Result<Bytes> {
        let bytes = self.read(path, caller).await?;
        let start = usize::try_from(offset)
            .unwrap_or(usize::MAX)
            .min(bytes.len());
        Ok(bytes.slice(start..start.saturating_add(limit).min(bytes.len())))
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

    /// A real local directory, confined to `root`.
    ///
    /// **Containment (item 489 step 4).** VFS paths are normalised, so a `..` in the request can't
    /// climb out, but that is lexical only: a symlink planted inside the root (by a restore, an
    /// unpacked archive, a checkout, or another process) used to be followed by `tokio::fs`. Every
    /// operation now resolves the path the way telos `path_jail` (`resolve_within`, in
    /// `telos-agent/src/tools/path_jail.rs`) says it must be resolved: component by component, never
    /// lexically. Of that model's two answers to a symlink component ("contain" or "refuse"), this
    /// resource takes **refuse**, matching `capture_logical`, which already refuses symlinks.
    ///
    /// Unlike `resolve_within`, which resolves and then hands a path to the caller, the walk here is
    /// fd-anchored: the root is opened once (an operator-chosen path, so it may itself go through
    /// symlinks), then each component is `openat`-ed from its parent's fd with `O_NOFOLLOW`, and the
    /// final operation (`openat`, `statat`, `mkdirat`, `unlinkat`, `renameat`) is applied to the
    /// parent fd. A symlink swapped in after any check is never followed, because there is no
    /// check-then-reopen-by-path step. Removing or renaming a symlink acts on the link itself, which
    /// stays inside the root. Non-unix builds refuse every disk operation (fail closed).
    pub struct DiskResource {
        root: PathBuf,
    }

    impl DiskResource {
        #[must_use]
        pub fn new(root: impl Into<PathBuf>) -> Self {
            Self { root: root.into() }
        }

        /// The components of a normalised VFS path, each one name (never empty, `.` or `..`).
        fn names(p: &VPath) -> Result<Vec<String>> {
            p.as_str()
                .split('/')
                .filter(|s| !s.is_empty())
                .map(|s| {
                    anyhow::ensure!(s != "." && s != "..", "disk: invalid path component {s:?}");
                    Ok(s.to_owned())
                })
                .collect()
        }

        /// Run one blocking, fd-anchored operation against the root.
        async fn jailed<T: Send + 'static>(
            &self,
            op: impl FnOnce(&Path) -> Result<T> + Send + 'static,
        ) -> Result<T> {
            let root = self.root.clone();
            tokio::task::spawn_blocking(move || op(&root)).await?
        }
    }

    fn kind(is_dir: bool) -> FileKind {
        if is_dir {
            FileKind::Dir
        } else {
            FileKind::File
        }
    }

    /// The fd-anchored walk. Every function takes the configured root and the path's components.
    #[cfg(unix)]
    mod jail {
        use crate::Result;
        use anyhow::Context;
        use rustix::fs::{self, AtFlags, FileType, Mode, OFlags, Stat};
        use rustix::io::Errno;
        use std::ffi::{CStr, CString};
        use std::io::{Read, Seek, Write};
        use std::os::fd::OwnedFd;
        use std::path::Path;

        fn dir_flags() -> OFlags {
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
        }

        pub(super) fn file_type(st: &Stat) -> FileType {
            FileType::from_raw_mode(st.st_mode)
        }

        fn io(name: &str, e: Errno) -> anyhow::Error {
            anyhow::Error::from(std::io::Error::from(e)).context(format!("disk: {name:?}"))
        }

        /// The error for a failed `openat`: name the symlink refusal when that is the cause.
        fn refuse(dir: &OwnedFd, name: &str, e: Errno) -> anyhow::Error {
            let is_link = fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)
                .is_ok_and(|st| file_type(&st) == FileType::Symlink);
            if is_link {
                anyhow::anyhow!("disk: {name:?} is a symlink; DiskResource refuses symlinks")
            } else {
                io(name, e)
            }
        }

        /// The root is the operator's choice, so it is opened following symlinks; nothing below it is.
        fn open_root(root: &Path) -> Result<OwnedFd> {
            fs::open(
                root,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .with_context(|| format!("disk: cannot open the resource root {}", root.display()))
        }

        /// Descend `names` from `dir`; each must be a real directory. `create` makes missing ones.
        fn walk(dir: OwnedFd, names: &[String], create: bool) -> Result<OwnedFd> {
            let mut cur = dir;
            for name in names {
                let name = name.as_str();
                cur = match fs::openat(&cur, name, dir_flags(), Mode::empty()) {
                    Ok(fd) => fd,
                    Err(Errno::NOENT) if create => {
                        match fs::mkdirat(&cur, name, Mode::from_raw_mode(0o777)) {
                            Ok(()) | Err(Errno::EXIST) => {}
                            Err(e) => return Err(io(name, e)),
                        }
                        fs::openat(&cur, name, dir_flags(), Mode::empty())
                            .map_err(|e| refuse(&cur, name, e))?
                    }
                    Err(e) => return Err(refuse(&cur, name, e)),
                };
            }
            Ok(cur)
        }

        /// The parent directory's fd and the leaf name. The root itself has no parent.
        fn parent<'a>(
            root: &Path,
            names: &'a [String],
            create: bool,
        ) -> Result<(OwnedFd, &'a str)> {
            let Some((leaf, dirs)) = names.split_last() else {
                anyhow::bail!("disk: the resource root itself cannot be the target");
            };
            Ok((walk(open_root(root)?, dirs, create)?, leaf.as_str()))
        }

        /// `(is_dir, size, mtime seconds)`, from `lstat`; a symlink leaf is refused.
        pub(super) fn stat(root: &Path, names: &[String]) -> Result<(bool, u64, Option<String>)> {
            let st = if names.is_empty() {
                fs::fstat(open_root(root)?)?
            } else {
                let (dir, leaf) = parent(root, names, false)?;
                let st =
                    fs::statat(&dir, leaf, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| io(leaf, e))?;
                anyhow::ensure!(
                    file_type(&st) != FileType::Symlink,
                    "disk: {leaf:?} is a symlink; DiskResource refuses symlinks"
                );
                st
            };
            Ok((
                file_type(&st) == FileType::Directory,
                u64::try_from(st.st_size).unwrap_or(0),
                u64::try_from(st.st_mtime).ok().map(|s| s.to_string()),
            ))
        }

        /// Open a regular file for reading. `O_NONBLOCK` keeps a FIFO from hanging the open.
        fn open_file(root: &Path, names: &[String]) -> Result<std::fs::File> {
            let (dir, leaf) = parent(root, names, false)?;
            let fd = fs::openat(
                &dir,
                leaf,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
                Mode::empty(),
            )
            .map_err(|e| refuse(&dir, leaf, e))?;
            anyhow::ensure!(
                file_type(&fs::fstat(&fd)?) == FileType::RegularFile,
                "disk: {leaf:?} is not a regular file"
            );
            Ok(std::fs::File::from(fd))
        }

        pub(super) fn read(root: &Path, names: &[String]) -> Result<Vec<u8>> {
            let mut out = Vec::new();
            open_file(root, names)?.read_to_end(&mut out)?;
            Ok(out)
        }

        pub(super) fn read_page(
            root: &Path,
            names: &[String],
            offset: u64,
            limit: usize,
        ) -> Result<Vec<u8>> {
            let mut file = open_file(root, names)?;
            file.seek(std::io::SeekFrom::Start(offset))?;
            let mut out = Vec::new();
            file.take(limit as u64).read_to_end(&mut out)?;
            Ok(out)
        }

        /// `(name, is_dir, size)` per entry, from `lstat`: a symlink entry is listed, never followed.
        pub(super) fn list(root: &Path, names: &[String]) -> Result<Vec<(String, bool, u64)>> {
            let dir = walk(open_root(root)?, names, false)?;
            let mut out = Vec::new();
            for entry in fs::Dir::read_from(&dir)? {
                let entry = entry?;
                let name = entry.file_name();
                if name == c"." || name == c".." {
                    continue;
                }
                // An entry removed between readdir and lstat is skipped, as `ls` would.
                let Ok(st) = fs::statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW) else {
                    continue;
                };
                out.push((
                    name.to_string_lossy().into_owned(),
                    file_type(&st) == FileType::Directory,
                    u64::try_from(st.st_size).unwrap_or(0),
                ));
            }
            Ok(out)
        }

        pub(super) fn write(root: &Path, names: &[String], data: &[u8]) -> Result<()> {
            let (dir, leaf) = parent(root, names, true)?;
            let fd = fs::openat(
                &dir,
                leaf,
                OFlags::WRONLY
                    | OFlags::CREATE
                    | OFlags::TRUNC
                    | OFlags::NOFOLLOW
                    | OFlags::CLOEXEC
                    | OFlags::NONBLOCK,
                Mode::from_raw_mode(0o666),
            )
            .map_err(|e| refuse(&dir, leaf, e))?;
            anyhow::ensure!(
                file_type(&fs::fstat(&fd)?) == FileType::RegularFile,
                "disk: {leaf:?} is not a regular file"
            );
            std::fs::File::from(fd).write_all(data)?;
            Ok(())
        }

        pub(super) fn mkdir(root: &Path, names: &[String]) -> Result<()> {
            walk(open_root(root)?, names, true).map(drop)
        }

        /// Remove the leaf. A symlink is unlinked itself (its target is never touched); a directory
        /// is emptied through fds opened `O_NOFOLLOW`, never by re-resolving a path.
        pub(super) fn remove(root: &Path, names: &[String], recursive: bool) -> Result<()> {
            anyhow::ensure!(!names.is_empty(), "refusing to remove the resource root");
            let (dir, leaf) = parent(root, names, false)?;
            let leaf = CString::new(leaf)?;
            remove_at(&dir, &leaf, recursive)
        }

        fn remove_at(dir: &OwnedFd, name: &CStr, recursive: bool) -> Result<()> {
            let st = fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
            if file_type(&st) != FileType::Directory {
                return Ok(fs::unlinkat(dir, name, AtFlags::empty())?);
            }
            if recursive {
                let sub = fs::openat(dir, name, dir_flags(), Mode::empty())?;
                let mut children = Vec::new();
                for entry in fs::Dir::read_from(&sub)? {
                    let entry = entry?;
                    let child = entry.file_name();
                    if child != c"." && child != c".." {
                        children.push(child.to_owned());
                    }
                }
                for child in &children {
                    remove_at(&sub, child, true)?;
                }
            }
            Ok(fs::unlinkat(dir, name, AtFlags::REMOVEDIR)?)
        }

        /// `renameat` between the two parents' fds: a symlink is moved as a link, never followed.
        pub(super) fn rename(root: &Path, from: &[String], to: &[String]) -> Result<()> {
            let (src, a) = parent(root, from, false)?;
            let (dst, b) = parent(root, to, true)?;
            Ok(fs::renameat(&src, a, &dst, b)?)
        }
    }

    /// Without `openat`/`O_NOFOLLOW` this resource cannot hold its containment promise, so it
    /// refuses rather than fall back to a check-then-open that a swapped symlink defeats.
    #[cfg(not(unix))]
    mod jail {
        use crate::Result;
        use std::path::Path;
        fn unsupported<T>() -> Result<T> {
            anyhow::bail!("disk: DiskResource containment needs openat/O_NOFOLLOW (unix only)")
        }
        pub(super) fn stat(_: &Path, _: &[String]) -> Result<(bool, u64, Option<String>)> {
            unsupported()
        }
        pub(super) fn read(_: &Path, _: &[String]) -> Result<Vec<u8>> {
            unsupported()
        }
        pub(super) fn read_page(_: &Path, _: &[String], _: u64, _: usize) -> Result<Vec<u8>> {
            unsupported()
        }
        pub(super) fn list(_: &Path, _: &[String]) -> Result<Vec<(String, bool, u64)>> {
            unsupported()
        }
        pub(super) fn write(_: &Path, _: &[String], _: &[u8]) -> Result<()> {
            unsupported()
        }
        pub(super) fn mkdir(_: &Path, _: &[String]) -> Result<()> {
            unsupported()
        }
        pub(super) fn remove(_: &Path, _: &[String], _: bool) -> Result<()> {
            unsupported()
        }
        pub(super) fn rename(_: &Path, _: &[String], _: &[String]) -> Result<()> {
            unsupported()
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

        fn disk_recovery_root(&self) -> Option<&Path> {
            Some(&self.root)
        }

        async fn capture_logical(
            &self,
            exclude: &[VPath],
            _caller: &Caller,
        ) -> Result<crate::history::LogicalTree> {
            let root = self.root.clone();
            let exclude = exclude.to_vec();
            tokio::task::spawn_blocking(move || {
                fn walk(
                    root: &Path,
                    path: &VPath,
                    exclude: &[VPath],
                    tree: &mut crate::history::LogicalTree,
                ) -> Result<()> {
                    if crate::history::excluded(path, exclude) {
                        return Ok(());
                    }
                    let host = root.join(path.as_str().trim_start_matches('/'));
                    let meta = std::fs::symlink_metadata(&host)?;
                    anyhow::ensure!(
                        !meta.file_type().is_symlink(),
                        "logical capture refuses symlinks: {}",
                        host.display()
                    );
                    if meta.is_dir() {
                        tree.insert(path.clone(), None);
                        for entry in std::fs::read_dir(&host)? {
                            let entry = entry?;
                            let name = entry
                                .file_name()
                                .into_string()
                                .map_err(|_| anyhow::anyhow!("non-UTF8 capture path"))?;
                            anyhow::ensure!(!name.contains(['/', '\\']), "invalid capture path");
                            walk(root, &path.join(&name), exclude, tree)?;
                        }
                    } else {
                        anyhow::ensure!(meta.is_file(), "logical capture refuses special files");
                        #[cfg(unix)]
                        {
                            use std::os::unix::fs::MetadataExt;
                            anyhow::ensure!(
                                meta.nlink() == 1,
                                "logical capture refuses hard links"
                            );
                        }
                        let bytes = std::fs::read(&host)?;
                        let after = std::fs::symlink_metadata(&host)?;
                        anyhow::ensure!(
                            after.is_file()
                                && !after.file_type().is_symlink()
                                && after.len() == meta.len()
                                && after.modified()? == meta.modified()?,
                            "file changed during capture"
                        );
                        tree.insert(path.clone(), Some(bytes));
                    }
                    Ok(())
                }
                // The root and its ancestors must be real directories. This is not a defense
                // against a hostile concurrent rename; authorized writers must be quiescent.
                for ancestor in root.ancestors() {
                    if !ancestor.as_os_str().is_empty() {
                        anyhow::ensure!(
                            !std::fs::symlink_metadata(ancestor)?
                                .file_type()
                                .is_symlink(),
                            "capture root has symlink ancestor"
                        );
                    }
                }
                let mut tree = crate::history::LogicalTree::new();
                walk(&root, &VPath::new("/"), &exclude, &mut tree)?;
                Ok(tree)
            })
            .await?
        }

        async fn stat(&self, p: &VPath, _c: &Caller) -> Result<Metadata> {
            let names = Self::names(p)?;
            let (is_dir, size, modified) = self.jailed(move |r| jail::stat(r, &names)).await?;
            Ok(Metadata {
                path: p.clone(),
                kind: kind(is_dir),
                size: Some(size),
                modified, // TODO: RFC-3339
                content_type: None,
            })
        }
        async fn read(&self, p: &VPath, _c: &Caller) -> Result<Bytes> {
            let names = Self::names(p)?;
            Ok(Bytes::from(
                self.jailed(move |r| jail::read(r, &names)).await?,
            ))
        }
        async fn read_page(
            &self,
            p: &VPath,
            _c: &Caller,
            offset: u64,
            limit: usize,
        ) -> Result<Bytes> {
            let names = Self::names(p)?;
            Ok(Bytes::from(
                self.jailed(move |r| jail::read_page(r, &names, offset, limit))
                    .await?,
            ))
        }
        async fn list(&self, p: &VPath, _c: &Caller) -> Result<Vec<DirEntry>> {
            let names = Self::names(p)?;
            let entries = self.jailed(move |r| jail::list(r, &names)).await?;
            Ok(entries
                .into_iter()
                .map(|(name, is_dir, size)| DirEntry {
                    name,
                    kind: kind(is_dir),
                    size: Some(size),
                })
                .collect())
        }
        async fn write(&self, p: &VPath, data: Bytes, _c: &Caller) -> Result<()> {
            let names = Self::names(p)?;
            self.jailed(move |r| jail::write(r, &names, &data)).await
        }
        async fn mkdir(&self, p: &VPath, _c: &Caller) -> Result<()> {
            let names = Self::names(p)?;
            self.jailed(move |r| jail::mkdir(r, &names)).await
        }
        async fn remove(&self, p: &VPath, recursive: bool, _c: &Caller) -> Result<()> {
            let names = Self::names(p)?;
            self.jailed(move |r| jail::remove(r, &names, recursive))
                .await
        }
        async fn rename(&self, from: &VPath, to: &VPath, _c: &Caller) -> Result<()> {
            let (from, to) = (Self::names(from)?, Self::names(to)?);
            self.jailed(move |r| jail::rename(r, &from, &to)).await
        }
    }
}

// ── feature-gated remote-backend resources ──────────────────────────────────
// Each is its own module below (`s3`, `github`, `lakehouse`, `mem`, `ferrousgate`), feature-gated.
// They're all implemented now; any future stub should still forward the `Caller` to ferrousgate.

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
        ObjectStore, ObjectStoreExt, PutPayload,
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
        http: reqwest::Client,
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
            let http = reqwest::Client::builder()
                .user_agent(USER_AGENT)
                .build()
                .context("building reqwest client for github")?;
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
                .header("Accept", "application/vnd.github+json");
            if let Some(t) = &self.token {
                req = req.bearer_auth(t);
            }
            let resp = req.send().await.with_context(|| format!("GET {url}"))?;
            let status = resp.status();
            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                anyhow::bail!("GitHub {status} on {}: {}", p.as_str(), body.trim());
            }
            resp.json::<ContentsResp>()
                .await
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
                        .with_context(|| format!("downloading {url}"))?
                        .error_for_status()
                        .with_context(|| format!("downloading {url}"))?;
                    Ok(resp
                        .bytes()
                        .await
                        .with_context(|| format!("reading body from {url}"))?)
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
// IcebergSink path (auspublic-core / extract4llm), not here. TODO: forward the Caller to ferrousgate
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
        http: reqwest::Client,
        spice_url: String,
    }

    impl LakehouseResource {
        pub fn new(spice_url: impl Into<String>) -> Result<Self> {
            let http = reqwest::Client::builder()
                .user_agent(USER_AGENT)
                .build()
                .context("building reqwest client for lakehouse")?;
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
                .header("Content-Type", "text/plain")
                .body(query.to_owned());
            // Per-Caller authn: forward the user's bearer when Spice is fronted by ferrousgate
            // (confused-deputy stop — without this, tenant tables would be readable as the worker).
            if let Some(t) = caller.token.as_deref().filter(|t| !t.is_empty()) {
                req = req.bearer_auth(t);
            }
            let resp = req.send().await.with_context(|| format!("POST {url}"))?;
            let status = resp.status();
            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                anyhow::bail!("Spice /v1/sql returned {status}: {}", body.trim());
            }
            resp.json::<serde_json::Value>()
                .await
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
    /// — confused-deputy stop: when mem-server is fronted by ferrousgate, that's the per-caller authz.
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
            // Never redirect a caller's bearer to another endpoint.
            let http = transport::http_client::Client::builder()
                .redirect(false)
                .build();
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
            let mut req = self
                .http
                .post(&url)
                .header("User-Agent", USER_AGENT)
                .header("Content-Type", "application/json")
                .body(serde_json::to_vec(body)?);
            if let Some(t) = caller.token.as_deref().filter(|t| !t.is_empty()) {
                req = req.header("Authorization", format!("Bearer {t}"));
            }
            let resp = req.send().await.context("mem-server request failed")?;
            let status = resp.status();
            if !status.is_success() {
                // Upstream error bodies may contain private memory or credentials.
                anyhow::bail!("mem-server returned {status}");
            }
            serde_json::from_slice::<R>(&resp.bytes().await)
                .context("parsing mem-server JSON response")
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

// Ferrousgate: the MCP tool catalog as files — `/<tool>/args.json` (write JSON args) → invoke →
// `/<tool>/result.json` (read result). Real, behind the `ferrousgate` feature — hand-rolled MCP
// JSON-RPC over reqwest (same wire shape as `agent-worker::FerrousgateClient::call_tool`). The
// `Caller`'s `token` is forwarded as the per-request `Authorization: Bearer` — confused-deputy
// stop: ferrousgate's per-caller `tools/call` authz check is what gates each invocation.
#[cfg(feature = "ferrousgate")]
pub use ferrousgate::FerrousgateResource;

#[cfg(feature = "ferrousgate")]
mod ferrousgate {

    // Artifacts: mount conduit's Plannotator-compatible artifact server as files.
    // Read-only browse over the catalog server's /v1/artifacts/* HTTP API.
    // Path tree:
    //   /projects                       — directory
    //   /projects/<project_id>           — directory (one per project)
    //   /artifacts                      — directory (top-level artifact listing)
    //   /artifacts/<artifact_id>         — JSON metadata of one artifact
    //   /artifacts/<artifact_id>/raw      — raw content (single version)
    //   /artifacts/<artifact_id>/versions — version listing
    //
    // Write path: /v1/artifacts/* POSTs (create_upload, upload_bytes, commit_upload).
    // agentvfs writes back via HTTP POST so any MCP client / shell pipeline can
    // publish artifacts by writing JSON into the upload staging path.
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

        /// Base URL of the conduit catalog server (e.g. `http://127.0.0.1:8181`).
        /// Caller's bearer token (`CONDUIT_SERVICE_TOKEN`) is forwarded on every request.
        pub struct ArtifactsResource {
            base: String,
            token: String,
            /// Per-session caches: list of projects, list of artifacts per project,
            /// per-artifact metadata. Each cache entry is invalidated by the TTL.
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
            /// Mount at `/artifacts` (catalog browse + raw read).
            pub fn mount_at_artifacts(base: impl Into<String>, token: impl Into<String>) -> Self {
                Self::new(base, token)
            }
            /// Mount at `/projects` (project browse + artifact listing).
            pub fn mount_at_projects(base: impl Into<String>, token: impl Into<String>) -> Self {
                Self::new(base, token)
            }

            async fn get_json(&self, path: &str) -> Result<Value> {
                let url = format!("{}{}", self.base, path);
                let resp = transport::client::get(&url, &self.token)
                    .await
                    .with_context(|| format!("artifacts GET {url}"))?;
                serde_json::from_slice(&resp)
                    .with_context(|| format!("artifacts parse {url}"))
                    .map_err(anyhow::Error::from)
            }
            async fn get_raw(&self, path: &str) -> Result<Bytes> {
                let url = format!("{}{}", self.base, path);
                transport::client::get(&url, &self.token)
                    .await
                    .with_context(|| format!("artifacts raw GET {url}"))
                    .map_err(anyhow::Error::from)
            }
            async fn post_json(&self, path: &str, body: &Value) -> Result<Value> {
                let url = format!("{}{}", self.base, path);
                let resp = transport::client::post(&url, &self.token, body)
                    .await
                    .with_context(|| format!("artifacts POST {url}"))?;
                serde_json::from_slice(&resp)
                    .with_context(|| format!("artifacts parse POST {url}"))
                    .map_err(anyhow::Error::from)
            }

            async fn cached_get(
                &self,
                key: VPath,
                fetcher: impl std::future::Future<Output = Result<Value>>,
            ) -> Result<Value> {
                // Cache lookup
                {
                    let cache = self.cache.lock().await;
                    if let Some((v, ts)) = cache.get(&key) {
                        if ts.elapsed() < self.ttl {
                            return Ok(v.clone());
                        }
                    }
                }
                // Fetch fresh
                let v = fetcher.await?;
                let mut cache = self.cache.lock().await;
                cache.insert(key, (v.clone(), std::time::Instant::now()));
                Ok(v)
            }
        }

        #[async_trait]
        impl Resource for ArtifactsResource {
            fn id(&self) -> &'static str {
                "artifacts"
            }
            fn caps(&self) -> Caps {
                // Read + Write + Lookup. No real sub-tree enumeration (artifact IDs
                // are content-addressed, not enumerable from the root).
                Caps {
                    read: true,
                    write: true,
                    lookup: true,
                    ..Caps::none()
                }
            }
            fn snapshotable(&self) -> bool {
                false
            }

            async fn list(&self, path: &VPath, _c: &Caller) -> Result<Vec<DirEntry>> {
                // /artifacts → list all artifacts (paginated)
                // /artifacts/<project> → list that project's artifacts
                // /projects → list projects
                if path.is_root() {
                    return Ok(vec![
                        DirEntry {
                            name: "artifacts".into(),
                            kind: FileKind::Dir,
                            size: None,
                        },
                        DirEntry {
                            name: "projects".into(),
                            kind: FileKind::Dir,
                            size: None,
                        },
                    ]);
                }
                let p = path.as_str();
                if p == "/artifacts" {
                    // List all projects (Plannotator shape — every artifact is in a project)
                    let v = self
                        .cached_get(path.clone(), async {
                            self.get_json("/v1/artifacts/projects").await
                        })
                        .await?;
                    let projects = v
                        .get("projects")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    return Ok(projects
                        .into_iter()
                        .filter_map(|proj| {
                            proj.get("id").and_then(Value::as_str).map(|id| DirEntry {
                                name: id.to_string(),
                                kind: FileKind::Dir,
                                size: None,
                            })
                        })
                        .collect());
                }
                if let Some(rest) = p.strip_prefix("/artifacts/") {
                    // /artifacts/<project_id> → list that project's artifacts
                    if !rest.contains('/') {
                        let project_id = rest;
                        let v = self
                            .cached_get(path.clone(), async {
                                let body = serde_json::json!({"projectId": project_id});
                                self.post_json("/v1/artifacts/projects/<id>/artifacts", &body)
                                    .await
                                    .or_else(|_| self.get_json("/v1/artifacts/projects").await)
                            })
                            .await?;
                        let arts = v
                            .get("artifacts")
                            .and_then(Value::as_array)
                            .cloned()
                            .unwrap_or_default();
                        return Ok(arts
                            .into_iter()
                            .filter_map(|a| {
                                a.get("id").and_then(Value::as_str).map(|id| DirEntry {
                                    name: format!("{id}.json"),
                                    kind: FileKind::File,
                                    size: None,
                                })
                            })
                            .collect());
                    }
                }
                if p == "/projects" {
                    let v = self
                        .cached_get(path.clone(), async {
                            self.get_json("/v1/artifacts/projects").await
                        })
                        .await?;
                    let projects = v
                        .get("projects")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    return Ok(projects
                        .into_iter()
                        .filter_map(|proj| {
                            proj.get("id").and_then(Value::as_str).map(|id| DirEntry {
                                name: id.to_string(),
                                kind: FileKind::Dir,
                                size: None,
                            })
                        })
                        .collect());
                }
                Ok(Vec::new())
            }

            async fn stat(&self, path: &VPath, _c: &Caller) -> Result<Metadata> {
                // /artifacts/<id> → file (JSON metadata)
                // /artifacts/<id>/raw → file (raw content)
                // /artifacts/<id>/versions → file (version list)
                let p = path.as_str();
                if let Some(rest) = p.strip_prefix("/artifacts/") {
                    let parts: Vec<&str> = rest.splitn(2, '/').collect();
                    if parts.len() == 1 {
                        // /artifacts/<id> → JSON metadata
                        let v = self
                            .cached_get(path.clone(), async {
                                let body = serde_json::json!({"artifactId": parts[0]});
                                self.post_json("/v1/artifacts/<id>", &body).await
                            })
                            .await?;
                        return Ok(Metadata {
                            path: path.clone(),
                            kind: FileKind::File,
                            size: None,
                            modified: None,
                            content_type: Some("application/json".into()),
                        });
                    }
                    if parts[1] == "raw" {
                        return Ok(Metadata {
                            path: path.clone(),
                            kind: FileKind::File,
                            size: None,
                            modified: None,
                            content_type: Some("application/octet-stream".into()),
                        });
                    }
                    if parts[1] == "versions" {
                        return Ok(Metadata {
                            path: path.clone(),
                            kind: FileKind::File,
                            size: None,
                            modified: None,
                            content_type: Some("application/json".into()),
                        });
                    }
                }
                // Default: directory
                Ok(Metadata {
                    path: path.clone(),
                    kind: FileKind::Dir,
                    size: None,
                    modified: None,
                    content_type: None,
                })
            }

            async fn read(&self, path: &VPath, _c: &Caller) -> Result<Bytes> {
                let p = path.as_str();
                if p == "/projects" {
                    let v = self.get_json("/v1/artifacts/projects").await?;
                    return Ok(Bytes::from(serde_json::to_vec(&v).unwrap_or_default()));
                }
                if p == "/artifacts" {
                    let v = self.get_json("/v1/artifacts/projects").await?;
                    return Ok(Bytes::from(serde_json::to_vec(&v).unwrap_or_default()));
                }
                if let Some(rest) = p.strip_prefix("/artifacts/") {
                    let parts: Vec<&str> = rest.splitn(2, '/').collect();
                    if parts.len() == 1 {
                        // /artifacts/<id> → JSON metadata
                        let body = serde_json::json!({"artifactId": parts[0]});
                        let v = self.post_json("/v1/artifacts/<id>", &body).await?;
                        return Ok(Bytes::from(
                            serde_json::to_vec_pretty(&v).unwrap_or_default(),
                        ));
                    }
                    if parts[1] == "raw" {
                        let body = serde_json::json!({"artifactId": parts[0]});
                        let v = self.post_json("/v1/artifacts/<id>", &body).await?;
                        let content = v.get("content").and_then(Value::as_str).unwrap_or("");
                        return Ok(Bytes::from(content.to_string()));
                    }
                    if parts[1] == "versions" {
                        let body = serde_json::json!({"artifactId": parts[0]});
                        let v = self.post_json("/v1/artifacts/<id>/versions", &body).await?;
                        return Ok(Bytes::from(
                            serde_json::to_vec_pretty(&v).unwrap_or_default(),
                        ));
                    }
                }
                // Default: return empty
                Ok(Bytes::new())
            }
        }
    }

    use super::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
    use anyhow::Context;
    use async_trait::async_trait;
    use bytes::Bytes;
    use serde::Deserialize;
    use std::collections::HashMap;
    use tokio::sync::Mutex;

    const USER_AGENT: &str = "agentvfs/0.1 (+https://tasmanian.cloud)";

    /// Mount the ferrousgate MCP tool catalogue as a subtree:
    /// - `/`                          — list tools (one dir per tool, named after MCP `tool.name`)
    /// - `/<tool>`                    — `args.json` + (after a write) `result.json`
    /// - `write(/<tool>/args.json)`   — POST `tools/call` with the JSON, stash the result
    /// - `read(/<tool>/result.json)`  — return the stashed result of the most recent write
    ///
    /// Stateful by necessity (write → invoke → read pattern): an internal `Mutex<HashMap<tool_name,
    /// result>>` holds the most-recent result per tool. For concurrent invocations of the same tool
    /// from one workspace, serialise by writing under distinct paths (e.g. `/<tool>/<run_id>/args.json`
    /// — TODO; v1 keys only on `<tool>`).
    pub struct FerrousgateResource {
        http: reqwest::Client,
        /// `{gate_url}/mcp` is the JSON-RPC endpoint (streamable-HTTP transport).
        gate_url: String,
        /// Most recent `tools/call` result per tool name. Wiped per write.
        inflight: Mutex<HashMap<String, serde_json::Value>>,
    }

    impl FerrousgateResource {
        pub fn new(gate_url: impl Into<String>) -> Result<Self> {
            let http = reqwest::Client::builder()
                .user_agent(USER_AGENT)
                .build()
                .context("building reqwest client for ferrousgate")?;
            Ok(Self {
                http,
                gate_url: gate_url.into(),
                inflight: Mutex::new(HashMap::new()),
            })
        }

        fn mcp_url(&self) -> String {
            format!("{}/mcp", self.gate_url.trim_end_matches('/'))
        }

        /// MCP `tools/list` → the available tool names. Auth = the Caller's bearer if provided
        /// (ferrousgate filters `tools/list` per-caller via SpiceDB `lookup_resources`); without a
        /// token, returns the public set (likely empty in production).
        async fn list_tools(&self, caller: &Caller) -> Result<Vec<String>> {
            let body = serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/list",
                "params": {},
            });
            let resp = self
                .bearer(self.http.post(self.mcp_url()), caller)
                .json(&body)
                .send()
                .await
                .with_context(|| format!("POST {} (tools/list)", self.mcp_url()))?;
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                anyhow::bail!("ferrousgate {status} on tools/list: {}", text.trim());
            }
            let v: serde_json::Value = serde_json::from_str(&text).with_context(|| {
                format!(
                    "parsing tools/list response: {}",
                    text.chars().take(200).collect::<String>()
                )
            })?;
            if let Some(e) = v.get("error") {
                anyhow::bail!("MCP error on tools/list: {e}");
            }
            let tools = v
                .pointer("/result/tools")
                .and_then(|t| t.as_array())
                .cloned()
                .unwrap_or_default();
            Ok(tools
                .into_iter()
                .filter_map(|t| t.get("name").and_then(|n| n.as_str()).map(str::to_owned))
                .collect())
        }

        /// MCP `tools/call` → return the `result` envelope.
        async fn call_tool(
            &self,
            tool: &str,
            args: serde_json::Value,
            caller: &Caller,
        ) -> Result<serde_json::Value> {
            let body = serde_json::json!({
                "jsonrpc": "2.0",
                "id": std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(1),
                "method": "tools/call",
                "params": { "name": tool, "arguments": args },
            });
            let resp = self
                .bearer(self.http.post(self.mcp_url()), caller)
                .json(&body)
                .send()
                .await
                .with_context(|| format!("POST {} (tools/call {tool})", self.mcp_url()))?;
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            if status.as_u16() == 401 {
                anyhow::bail!("ferrousgate 401 on {tool}: caller token rejected or revoked");
            }
            if status.as_u16() == 403 {
                anyhow::bail!("ferrousgate 403 on {tool}: caller not authorised");
            }
            if !status.is_success() {
                anyhow::bail!("ferrousgate {status} on {tool}: {}", text.trim());
            }
            let v: serde_json::Value = serde_json::from_str(&text)
                .with_context(|| format!("parsing tools/call response for {tool}"))?;
            if let Some(e) = v.get("error") {
                anyhow::bail!("MCP error on {tool}: {e}");
            }
            Ok(v.get("result").cloned().unwrap_or(v))
        }

        fn bearer(&self, req: reqwest::RequestBuilder, caller: &Caller) -> reqwest::RequestBuilder {
            match caller.token.as_deref().filter(|t| !t.is_empty()) {
                Some(t) => req.bearer_auth(t),
                None => req,
            }
        }
    }

    /// Classify a path under the mount: the root, a `/<tool>` dir, a `/<tool>/{args,result}.json`
    /// file (the only files a tool dir holds), or anything else.
    enum Parsed<'a> {
        Root,
        ToolDir,
        ToolFile(&'a str, &'a str), // (tool, "args.json" | "result.json")
        Other,
    }
    fn parse(p: &VPath) -> Parsed<'_> {
        let parts: Vec<&str> = p
            .as_str()
            .trim_start_matches('/')
            .split('/')
            .filter(|s| !s.is_empty())
            .collect();
        match *parts.as_slice() {
            [] => Parsed::Root,
            [_] => Parsed::ToolDir,
            [tool, file] if file == "args.json" || file == "result.json" => {
                Parsed::ToolFile(tool, file)
            }
            _ => Parsed::Other,
        }
    }

    #[async_trait]
    impl Resource for FerrousgateResource {
        fn id(&self) -> &'static str {
            "tools"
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

        async fn stat(&self, p: &VPath, c: &Caller) -> Result<Metadata> {
            match parse(p) {
                Parsed::Root | Parsed::ToolDir => Ok(Metadata {
                    path: p.clone(),
                    kind: FileKind::Dir,
                    size: None,
                    modified: None,
                    content_type: None,
                }),
                Parsed::ToolFile(_, _) => {
                    let _ = c; // (tool existence check would require a tools/list — skipped; v1 trusts the path)
                    Ok(Metadata {
                        path: p.clone(),
                        kind: FileKind::File,
                        size: None,
                        modified: None,
                        content_type: Some("application/json".into()),
                    })
                }
                Parsed::Other => anyhow::bail!(
                    "{}: not a tool path (expected /<tool> or /<tool>/{{args,result}}.json)",
                    p.as_str()
                ),
            }
        }

        async fn list(&self, p: &VPath, c: &Caller) -> Result<Vec<DirEntry>> {
            match parse(p) {
                Parsed::Root => {
                    let names = self.list_tools(c).await?;
                    Ok(names
                        .into_iter()
                        .map(|n| DirEntry {
                            name: n,
                            kind: FileKind::Dir,
                            size: None,
                        })
                        .collect())
                }
                Parsed::ToolDir => Ok(vec![
                    DirEntry {
                        name: "args.json".into(),
                        kind: FileKind::File,
                        size: None,
                    },
                    DirEntry {
                        name: "result.json".into(),
                        kind: FileKind::File,
                        size: None,
                    },
                ]),
                _ => anyhow::bail!("{}: not a directory", p.as_str()),
            }
        }

        async fn read(&self, p: &VPath, _c: &Caller) -> Result<Bytes> {
            match parse(p) {
                Parsed::ToolFile(tool, "result.json") => {
                    let map = self.inflight.lock().await;
                    let v = map.get(tool).cloned().unwrap_or(serde_json::Value::Null);
                    let s = serde_json::to_string_pretty(&v).unwrap_or_default();
                    Ok(Bytes::from(s + "\n"))
                }
                Parsed::ToolFile(_, "args.json") => Ok(Bytes::from_static(b"{}\n")),
                _ => anyhow::bail!("{}: not a regular file (read /<tool>/result.json after writing /<tool>/args.json)", p.as_str()),
            }
        }

        async fn write(&self, p: &VPath, data: Bytes, c: &Caller) -> Result<()> {
            let Parsed::ToolFile(tool, "args.json") = parse(p) else {
                anyhow::bail!("{}: write the tool args to /<tool>/args.json (the rest of the tree is read-only)", p.as_str());
            };
            let args: serde_json::Value = if data.is_empty() {
                serde_json::Value::Object(serde_json::Map::new())
            } else {
                serde_json::from_slice(&data)
                    .with_context(|| format!("parsing {} as JSON args for {}", p.as_str(), tool))?
            };
            let result = self.call_tool(tool, args, c).await?;
            let mut map = self.inflight.lock().await;
            map.insert(tool.to_owned(), result);
            Ok(())
        }
        async fn mkdir(&self, p: &VPath, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: tool catalog has no mkdir — tools are discovered from ferrousgate's tools/list", p.as_str())
        }
        async fn remove(&self, p: &VPath, _r: bool, _c: &Caller) -> Result<()> {
            anyhow::bail!(
                "{}: tool catalog has no remove — manage gated tools via ferrousgate / SpiceDB",
                p.as_str()
            )
        }
        async fn rename(&self, from: &VPath, _to: &VPath, _c: &Caller) -> Result<()> {
            anyhow::bail!("{}: tool catalog has no rename", from.as_str())
        }
    }

    /// Permissive shape we'd ideally deserialise the `tools/list` response into; kept inline for now.
    #[derive(Debug, Deserialize)]
    #[allow(dead_code)] // for future typed access — current code reads via Value pointers
    struct ToolInfo {
        name: String,
        #[serde(default)]
        description: Option<String>,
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

#[cfg(feature = "iotadb")]
mod iotadb_resource;
#[cfg(feature = "iotadb")]
pub use iotadb_resource::{iotadb_store, IotadbResource};

#[cfg(feature = "iotadb")]
mod iotadb_core_resource;
#[cfg(feature = "iotadb")]
pub use iotadb_core_resource::{chunk_store as iotadb_chunk_store, IotadbCoreResource};
