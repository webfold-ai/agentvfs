//! Completed calls in a host-owned, single-workspace directory. Only the publisher writes here.
use crate::{Caller, Caps, DirEntry, FileKind, Metadata, Resource, Result, VPath};
use anyhow::{ensure, Context};
use async_trait::async_trait;
use bytes::Bytes;
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

pub const MOUNT: &str = "/_tools_results";
const MAX_BYTES: usize = 8 * 1024 * 1024;
static NEXT: AtomicU64 = AtomicU64::new(0);

pub struct CallResults {
    root: PathBuf,
}

#[derive(Serialize)]
pub struct SavedResult {
    pub path: String,
    pub content_type: &'static str,
    pub bytes: usize,
}

impl CallResults {
    pub fn open(root: &Path) -> Result<Self> {
        ensure!(
            root.is_absolute() && root.is_dir(),
            "expected an existing absolute result directory"
        );
        Ok(Self {
            root: root.canonicalize()?,
        })
    }

    /// Publish complete bytes without ever replacing a previous call. A staging file left by
    /// process death cannot be discovered through the result mount.
    pub async fn save(&self, bytes: &[u8]) -> Result<SavedResult> {
        ensure!(bytes.len() <= MAX_BYTES, "result exceeds 8 MiB");
        let (ext, content_type) = if serde_json::from_slice::<serde_json::Value>(bytes).is_ok() {
            ("json", "application/json")
        } else if std::str::from_utf8(bytes).is_ok() && !bytes.contains(&0) {
            ("txt", "text/plain")
        } else {
            ("bin", "application/octet-stream")
        };
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let id = format!(
            "{now:032x}{:08x}{:016x}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let name = format!("{id}.{ext}");
        let temporary = self.root.join(format!(".{id}.partial"));
        let mut output = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .await?;
        let published = async {
            output.write_all(bytes).await?;
            output.sync_all().await?;
            drop(output);
            fs::hard_link(&temporary, self.root.join(&name)).await
        }
        .await;
        let _ = fs::remove_file(&temporary).await;
        published.context("publishing completed result")?;
        Ok(SavedResult {
            path: format!("{MOUNT}/{name}"),
            content_type,
            bytes: bytes.len(),
        })
    }

    fn valid(name: &str) -> bool {
        name.split_once('.').is_some_and(|(id, ext)| {
            id.len() == 56
                && id.bytes().all(|c| c.is_ascii_hexdigit())
                && matches!(ext, "json" | "txt" | "bin")
        })
    }

    async fn file(&self, p: &VPath) -> Result<fs::File> {
        let name = p.as_str().trim_start_matches('/');
        ensure!(Self::valid(name), "unknown result file");
        let path = self.root.join(name);
        ensure!(
            fs::symlink_metadata(&path).await?.is_file(),
            "expected a regular result"
        );
        Ok(fs::File::open(path).await?)
    }
}

#[async_trait]
impl Resource for CallResults {
    fn id(&self) -> &'static str {
        "call-results"
    }
    fn caps(&self) -> Caps {
        Caps::read_only()
    }

    async fn stat(&self, p: &VPath, _: &Caller) -> Result<Metadata> {
        let (kind, size) = if p.is_root() {
            (FileKind::Dir, None)
        } else {
            (
                FileKind::File,
                Some(self.file(p).await?.metadata().await?.len()),
            )
        };
        Ok(Metadata {
            path: p.clone(),
            kind,
            size,
            modified: None,
            content_type: None,
        })
    }
    async fn read(&self, p: &VPath, c: &Caller) -> Result<Bytes> {
        self.read_page(p, c, 0, MAX_BYTES).await
    }
    async fn read_page(&self, p: &VPath, _: &Caller, offset: u64, limit: usize) -> Result<Bytes> {
        let mut file = self.file(p).await?;
        file.seek(std::io::SeekFrom::Start(offset)).await?;
        let mut buf = Vec::new();
        file.take(limit.min(MAX_BYTES) as u64)
            .read_to_end(&mut buf)
            .await?;
        Ok(Bytes::from(buf))
    }
    async fn list(&self, p: &VPath, _: &Caller) -> Result<Vec<DirEntry>> {
        ensure!(p.is_root(), "expected result directory");
        let mut files = fs::read_dir(&self.root).await?;
        let mut entries = Vec::new();
        while let Some(file) = files.next_entry().await? {
            let name = file.file_name().to_string_lossy().into_owned();
            if Self::valid(&name) && file.file_type().await?.is_file() {
                entries.push(DirEntry {
                    name,
                    kind: FileKind::File,
                    size: Some(file.metadata().await?.len()),
                });
            }
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }
    async fn write(&self, _: &VPath, _: Bytes, _: &Caller) -> Result<()> {
        anyhow::bail!("read-only result")
    }
    async fn mkdir(&self, _: &VPath, _: &Caller) -> Result<()> {
        anyhow::bail!("read-only result")
    }
    async fn remove(&self, _: &VPath, _: bool, _: &Caller) -> Result<()> {
        anyhow::bail!("read-only result")
    }
    async fn rename(&self, _: &VPath, _: &VPath, _: &Caller) -> Result<()> {
        anyhow::bail!("read-only result")
    }
}
