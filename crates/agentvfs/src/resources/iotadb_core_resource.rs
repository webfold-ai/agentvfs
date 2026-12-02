//! `IotadbCoreResource` — the substrate-direct mount of the `iotadb-core` chunk/object layer.
//!
//! Sister to [`IotadbResource`] (which mounts the canonical `iotadb::Table`). This one
//! mounts the *chunk/object* layer that the canonical store is too thin to host — the
//! content-addressed chunks that back garage/rustfs/wasabi/AWS-style object stores,
//! the ThingsBoard/SCADA MQTT v3.1.1 edge transport, and the Garage `db.sqlite` reader.
//!
//! # Path layout
//!
//! ```text
//! /<mount>/<prefix>/<key-path>
//! ```
//!
//! where `<prefix>` is the bucket / channel / table-name and `<key-path>` is the
//! object key inside it. Unlike `IotadbResource`, the keys are content-addressed
//! by default (BLAKE3 hash) — moving a dataset between backends is a pure
//! `get(hash)` / `put(hash)` copy, idempotent and deduplicated.
//!
//! # Why both `IotadbResource` and `IotadbCoreResource`?
//!
//! The canonical `iotadb` crate's `Store` is a typed multi-store substrate (~16
//! `LiveSource` kinds via `LiveSource::from_str`). The `iotadb-core` extracted crate
//! adds the chunk/object layer that's too heavy for the canonical store to host
//! (`S3ChunkBackend` over `transport::sync::s3::S3`, native MQTT v3.1.1, read-only
//! Garage SQLite reader). Both are first-class substrate; both are mounted as files;
//! pick the right one for the right layer.
//!
//! # Substrate-direct
//!
//! Reads go through `iotadb-core`'s own `ChunkBackend` trait (or its native MQTT
//! client / SQLite reader). No HTTP, no JSON-on-the-wire, no SDK. The agent's
//! `cat /chunkstore/garage/chunks/<blake3-hash>` is bytes from iotadb-core's
//! `S3ChunkBackend`, with the same `transport::sync::s3::S3` SigV4 client it
//! uses internally.

use super::{Caller, Caps, DirEntry, Metadata, Resource, Result, VPath};
use anyhow::anyhow;
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::Arc;

/// The substrate-direct mount of a `iotadb-core` chunk store.
///
/// In production this wraps `iotadb_core::S3ChunkBackend` (over `transport::sync::s3::S3`)
/// for S3-compatible storage, or `iotadb_core::mqtt::Client` for the SCADA edge, or
/// `iotadb_core::sqlite::Reader` for read-only Garage `db.sqlite`. In tests it wraps
/// an in-memory `HashMap<String, Bytes>` keyed by content hash.
pub struct IotadbCoreResource {
    chunk_store: Arc<dyn chunk_store::ChunkStore>,
}

impl IotadbCoreResource {
    /// Wrap a iotadb-core `ChunkStore` (the substrate's content-addressed chunk layer
    /// — same bytes whether read through bash, iotadb-core, or `std::fs::read`).
    pub fn new(chunk_store: Arc<dyn chunk_store::ChunkStore>) -> Self {
        Self { chunk_store }
    }
}

/// Substrate chunk-store contract agentvfs depends on. Production wraps iotadb-core's
/// `S3ChunkBackend` (the chunk/object layer the canonical `iotadb::Store` is too thin to
/// host); tests wrap an in-memory map.
pub mod chunk_store {
    use super::DirEntry;
    use bytes::Bytes;
    use std::io;

    /// The substrate chunk-store contract. Content-addressed — the key IS the BLAKE3 hash,
    /// so `get` / `put` / `has` are stable across substrate migrations.
    pub trait ChunkStore: Send + Sync {
        /// Fetch a chunk by hash. `Ok(None)` when the backend doesn't hold it.
        fn get(&self, hash: &str) -> io::Result<Option<Bytes>>;
        /// Store a chunk. Idempotent: storing an existing hash is a no-op.
        fn put(&self, hash: &str, data: Bytes) -> io::Result<()>;
        /// True if the backend holds `hash`.
        fn has(&self, hash: &str) -> io::Result<bool>;
        /// Optional: list chunks under a prefix. `None` means the backend doesn't support
        /// listing (S3's `ListObjects` is the canonical case — iotadb-core's
        /// `S3ChunkBackend` can opt into it via the `ListObjectsV2` wire shape).
        fn list(&self, prefix: &str) -> io::Result<Option<Vec<DirEntry>>>;
        fn id(&self) -> &'static str;
    }
}

/// In-memory chunk store for tests. Mirrors the `ChunkStore` trait 1:1.
pub struct InMemoryChunkStore {
    id: &'static str,
    inner: tokio::sync::Mutex<std::collections::BTreeMap<String, Bytes>>,
}

impl InMemoryChunkStore {
    pub fn new(id: &'static str) -> Self {
        Self {
            id,
            inner: tokio::sync::Mutex::new(std::collections::BTreeMap::new()),
        }
    }
}

impl chunk_store::ChunkStore for InMemoryChunkStore {
    fn get(&self, hash: &str) -> std::io::Result<Option<Bytes>> {
        let g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!(
                "iotadb-core InMemoryChunkStore lock poisoned or held: {e}"
            ))
        })?;
        Ok(g.get(hash).cloned())
    }
    fn put(&self, hash: &str, data: Bytes) -> std::io::Result<()> {
        let mut g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!(
                "iotadb-core InMemoryChunkStore lock poisoned or held: {e}"
            ))
        })?;
        g.insert(hash.to_string(), data);
        Ok(())
    }
    fn has(&self, hash: &str) -> std::io::Result<bool> {
        let g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!(
                "iotadb-core InMemoryChunkStore lock poisoned or held: {e}"
            ))
        })?;
        Ok(g.contains_key(hash))
    }
    fn list(&self, prefix: &str) -> std::io::Result<Option<Vec<DirEntry>>> {
        let g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!(
                "iotadb-core InMemoryChunkStore lock poisoned or held: {e}"
            ))
        })?;
        let out: Vec<DirEntry> = g
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| DirEntry {
                name: k.clone(),
                kind: super::FileKind::File,
                size: Some(v.len() as u64),
            })
            .take(1024)
            .collect();
        Ok(Some(out))
    }
    fn id(&self) -> &'static str {
        self.id
    }
}

/// Split the agent's `/<mount>/<prefix>/<key-path>` into `(prefix, key)`. The mount
/// root is the special case (both empty).
fn split_path(path: &VPath) -> (Option<String>, Option<String>) {
    let s = path.as_str();
    if s == "/" || s.is_empty() {
        return (None, None);
    }
    let trimmed = s.trim_start_matches('/');
    let (prefix, rest) = match trimmed.find('/') {
        Some(i) => (trimmed[..i].to_string(), Some(trimmed[i + 1..].to_string())),
        None => (trimmed.to_string(), None),
    };
    (Some(prefix), rest)
}

#[async_trait]
impl Resource for IotadbCoreResource {
    fn id(&self) -> &'static str {
        "iotadb-core"
    }

    fn caps(&self) -> Caps {
        Caps {
            read: true,
            write: true,
            list: true,
            mkdir: false,
            remove: true,
            rename: false,
        }
    }

    async fn stat(&self, path: &VPath, _caller: &Caller) -> Result<Metadata> {
        let (prefix, key) = split_path(path);
        let key = key.ok_or_else(|| anyhow!("iotadb-core stat needs a key after the prefix"))?;
        let prefix = prefix
            .ok_or_else(|| anyhow!("iotadb-core stat needs a prefix (e.g. /<prefix>/<key>)"))?;
        let full_key = format!("{prefix}/{key}");
        match self.chunk_store.get(&full_key)? {
            Some(bytes) => Ok(Metadata {
                path: path.clone(),
                kind: super::FileKind::File,
                size: Some(bytes.len() as u64),
                modified: None,
                content_type: None,
            }),
            None => Err(anyhow!("no such chunk `{full_key}` in iotadb-core store")),
        }
    }

    async fn read(&self, path: &VPath, _caller: &Caller) -> Result<Bytes> {
        let (prefix, key) = split_path(path);
        let key = key.ok_or_else(|| anyhow!("iotadb-core read needs a key after the prefix"))?;
        let prefix = prefix
            .ok_or_else(|| anyhow!("iotadb-core read needs a prefix (e.g. /<prefix>/<key>)"))?;
        let full_key = format!("{prefix}/{key}");
        self.chunk_store
            .get(&full_key)?
            .ok_or_else(|| anyhow!("no such chunk `{full_key}` in iotadb-core store"))
    }

    async fn list(&self, path: &VPath, _caller: &Caller) -> Result<Vec<DirEntry>> {
        let (prefix, key_prefix) = split_path(path);
        match (prefix, key_prefix) {
            // mount root: list the prefixes the backend exposes
            (None, _) => {
                // The in-memory chunk store doesn't model prefix-buckets separately
                // (it has flat key→value). For the real S3ChunkBackend the prefix list
                // is the ListBuckets result. We surface that boundary by returning
                // a single virtual "chunks/" dir when listing the mount root — the
                // real S3 version will replace this with bucket-list semantics.
                Ok(vec![DirEntry {
                    name: "chunks".to_string(),
                    kind: super::FileKind::Dir,
                    size: None,
                }])
            }
            // prefix/<key-prefix>: forward to the chunk store's optional list
            (Some(prefix), key_prefix) => {
                let query_prefix = match key_prefix {
                    Some(kp) if !kp.is_empty() => format!("{prefix}/{kp}"),
                    _ => prefix.clone(),
                };
                match self.chunk_store.list(&query_prefix)? {
                    Some(entries) => Ok(entries),
                    None => Err(anyhow!(
                        "iotadb-core list not supported by this chunk store backend"
                    )),
                }
            }
        }
    }

    async fn write(&self, path: &VPath, data: Bytes, _caller: &Caller) -> Result<()> {
        let (prefix, key) = split_path(path);
        let key = key.ok_or_else(|| anyhow!("iotadb-core write needs a key after the prefix"))?;
        let prefix = prefix
            .ok_or_else(|| anyhow!("iotadb-core write needs a prefix (e.g. /<prefix>/<key>)"))?;
        let full_key = format!("{prefix}/{key}");
        self.chunk_store.put(&full_key, data)?;
        Ok(())
    }

    async fn mkdir(&self, _path: &VPath, _caller: &Caller) -> Result<()> {
        Err(anyhow!(
            "iotadb-core is content-addressed — no directories at the substrate layer"
        ))
    }

    async fn remove(&self, path: &VPath, _recursive: bool, _caller: &Caller) -> Result<()> {
        let (_prefix, _key) = split_path(path);
        let _key =
            _key.ok_or_else(|| anyhow!("iotadb-core remove needs a key after the prefix"))?;
        // Content-addressed chunks can't be "deleted" in the S3 sense — they'd need
        // a tombstone + GC. For the substrate-direct mount we surface this as an error
        // and leave tombstone lifecycle to the chunk-store implementation.
        Err(anyhow!(
            "iotadb-core chunks are content-addressed — delete is tombstone + GC, not exposed here"
        ))
    }

    async fn rename(&self, _from: &VPath, _to: &VPath, _caller: &Caller) -> Result<()> {
        Err(anyhow!(
            "iotadb-core is content-addressed — rename is `cp + rm` at the substrate layer"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn alice_agent() -> Caller {
        Caller::default()
    }

    #[tokio::test]
    async fn put_and_get_chunk_by_hash() {
        let store: Arc<dyn chunk_store::ChunkStore> =
            Arc::new(InMemoryChunkStore::new("test-iotadb-core"));
        let r = IotadbCoreResource::new(store);
        let hash = "blake3:7f83b1657ff1fc53b92dc18148a1d65dfc2d4b1fa3d677284addd200126d9069";
        r.write(
            &VPath::new(&format!("/chunks/{hash}")),
            Bytes::from_static(b"hello, content-addressed world"),
            &alice_agent(),
        )
        .await
        .expect("write");
        let got = r
            .read(&VPath::new(&format!("/chunks/{hash}")), &alice_agent())
            .await
            .expect("read");
        assert_eq!(got, Bytes::from_static(b"hello, content-addressed world"));
    }

    #[tokio::test]
    async fn stat_returns_size_of_chunk() {
        let store: Arc<dyn chunk_store::ChunkStore> =
            Arc::new(InMemoryChunkStore::new("test-iotadb-core"));
        let r = IotadbCoreResource::new(store);
        let hash = "blake3:abc";
        let payload = b"x".repeat(1024);
        r.write(
            &VPath::new(&format!("/chunks/{hash}")),
            Bytes::copy_from_slice(&payload),
            &alice_agent(),
        )
        .await
        .unwrap();
        let md = r
            .stat(&VPath::new(&format!("/chunks/{hash}")), &alice_agent())
            .await
            .expect("stat");
        assert_eq!(md.size, Some(1024));
    }

    #[tokio::test]
    async fn list_at_mount_root_surfaces_chunks_dir() {
        let store: Arc<dyn chunk_store::ChunkStore> =
            Arc::new(InMemoryChunkStore::new("test-iotadb-core"));
        let r = IotadbCoreResource::new(store);
        let entries = r
            .list(&VPath::new("/"), &alice_agent())
            .await
            .expect("list");
        let names: Vec<String> = entries.into_iter().map(|e| e.name).collect();
        assert!(names.contains(&"chunks".to_string()));
    }

    #[tokio::test]
    async fn list_under_prefix_returns_chunks_with_prefix() {
        let store: Arc<dyn chunk_store::ChunkStore> =
            Arc::new(InMemoryChunkStore::new("test-iotadb-core"));
        let r = IotadbCoreResource::new(store);
        for h in ["blake3:aa", "blake3:ab", "blake3:cc"] {
            r.write(
                &VPath::new(&format!("/chunks/{h}")),
                Bytes::from_static(b"x"),
                &alice_agent(),
            )
            .await
            .unwrap();
        }
        let entries = r
            .list(&VPath::new("/chunks/blake3:a"), &alice_agent())
            .await
            .expect("list");
        let names: Vec<String> = entries.into_iter().map(|e| e.name).collect();
        assert!(names.iter().any(|n| n.starts_with("chunks/blake3:aa")));
        assert!(names.iter().any(|n| n.starts_with("chunks/blake3:ab")));
        assert!(!names.iter().any(|n| n.starts_with("chunks/blake3:cc")));
    }

    #[tokio::test]
    async fn missing_chunk_returns_error() {
        let store: Arc<dyn chunk_store::ChunkStore> =
            Arc::new(InMemoryChunkStore::new("test-iotadb-core"));
        let r = IotadbCoreResource::new(store);
        let err = r
            .read(&VPath::new("/chunks/blake3:does-not-exist"), &alice_agent())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no such chunk"));
    }

    #[tokio::test]
    async fn path_without_prefix_is_rejected() {
        let store: Arc<dyn chunk_store::ChunkStore> =
            Arc::new(InMemoryChunkStore::new("test-iotadb-core"));
        let r = IotadbCoreResource::new(store);
        let err = r.read(&VPath::new("/"), &alice_agent()).await.unwrap_err();
        assert!(err.to_string().contains("needs a key"));
    }

    #[tokio::test]
    async fn remove_on_content_addressed_chunk_is_tombstone_not_direct() {
        // Content-addressed chunks can't be deleted in the S3 sense; the substrate's
        // GC handles it. The mount surfaces this as an explanatory error so the agent
        // sees the constraint instead of silently failing.
        let store: Arc<dyn chunk_store::ChunkStore> =
            Arc::new(InMemoryChunkStore::new("test-iotadb-core"));
        let r = IotadbCoreResource::new(store);
        r.write(
            &VPath::new("/chunks/blake3:xyz"),
            Bytes::from_static(b"x"),
            &alice_agent(),
        )
        .await
        .unwrap();
        let err = r
            .remove(&VPath::new("/chunks/blake3:xyz"), false, &alice_agent())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("content-addressed"));
    }

    #[tokio::test]
    async fn mkdir_returns_substrate_layer_error() {
        let store: Arc<dyn chunk_store::ChunkStore> =
            Arc::new(InMemoryChunkStore::new("test-iotadb-core"));
        let r = IotadbCoreResource::new(store);
        let err = r
            .mkdir(&VPath::new("/chunks/anywhere"), &alice_agent())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("content-addressed"));
    }
}
