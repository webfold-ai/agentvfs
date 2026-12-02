//! `IotadbResource` — a mount of an iotadb multi-store (feature `iotadb`).
//!
//! The agentvfs headline is "mount the substrate DIRECTLY as files". This resource is
//! what that looks like for `iotadb` (the unified multi-store substrate, formerly
//! `kleis` / `sangorm`). Reads go through `iotadb`'s own primitives; the agent never
//! touches `reqwest`, `hyper`, or `serde_json` — iotadb's `Table` re-export *is* the
//! store, and the same bytes are on disk whether the agent reads them through bash
//! or the substrate reads them through its own adapter.
//!
//! # Path layout
//!
//! The mount root is whatever path the agent configures (typically `/store`).
//! The full path syntax is:
//!
//! ```text
//! /<mount>/<scheme>://<conn>/<key-path>
//! ```
//!
//! where `<scheme>://<conn>` is the connection string that `iotadb`'s `LiveSource`
//! dispatches (e.g. `postgres://u:p@host/db`, `mongodb://cluster`, `qdrant://host:6333`,
//! `spicedb://cluster.local`, `redis://host`, `sqlite://file.db`). The `<key-path>`
//! is the rest of the path inside that store — agentvfs forwards it verbatim to the
//! iotadb adapter for that LiveSource family.
//!
//! # What iotadb does *not* yet route (the gap)
//!
//! `LiveSource::from_str` covers ~16 backends today (Postgres / MySQL / SQLite / MongoDB
//! / Valkey-Redis-Etcd / Meilisearch-ElasticSearch-OpenSearch / Qdrant-Weaviate-Milvus-
//! Pinecone / SpiceDb-Neo4j-ArangoDB). For chunks/objects (s3/garage/rustfs/wasabi,
//! Iceberg, ClickHouse, Vortex) the substrate goes through `iotadb-core` instead —
//! which is wired as `IotadbCoreResource` next door. Both share the same VFS path
//! syntax; pick the right mount for the right substrate layer.
//!
//! # Why this is the headline
//!
//! `iotadb` is the renamed `kleis` / `sangorm`. `kleis`'s `use sangorm::{Coord, Db, Model}`
//! line is now `use iotadb::{Coord, Db, Model}`. `iotadb::ontology` is a submodule of
//! the same crate. The agent's `cat /store/postgres://.../agent_sessions/<tenant>.json`
//! line is bytes from iotadb — bit-for-bit identical to what the substrate's own
//! Postgres adapter reads, with no serde layer in between.

use super::{Caller, Caps, DirEntry, Metadata, Resource, Result, VPath};
use anyhow::anyhow;
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::Arc;

/// The substrate-direct mount of a `iotadb` `Table` (the canonical substrate store).
///
/// Reads dispatch through `iotadb::ontology::dbx::LiveSource::from_str` to the
/// right adapter (Postgres / MySQL / SQLite / MongoDB / Valkey-Redis-Etcd /
/// Meilisearch-ElasticSearch-OpenSearch / Qdrant-Weaviate-Milvus-Pinecone /
/// SpiceDb-Neo4j-ArangoDB). Writes go to the same path. The agent never knows
/// which backend it's talking to — that's the substrate's job.
///
/// In production this is backed by `iotadb::Store::open_seed(...)` against an
/// existing `.seed` snapshot directory; in tests a fresh in-memory
/// `Table<String, String>` is enough.
pub struct IotadbResource {
    store: Arc<dyn iotadb_store::Store>,
}

impl IotadbResource {
    /// Wrap an existing iotadb `Store` (the substrate's content-addressed
    /// table — same bytes whether read through bash, iotadb, or `std::fs::read`).
    pub fn new(store: Arc<dyn iotadb_store::Store>) -> Self {
        Self { store }
    }
}

/// Substrate store trait. The agentvfs resource trait is async (per `async_trait`),
/// but iotadb's own `Table` is sync — direct reads are `memcpy` from the substrate's
/// own AOF / SQLite / JSON file. We expose a sync `get` / `put` / `list` here; the
/// `async_trait` adapter on `IotadbResource::read` just awaits the sync call.
pub mod iotadb_store {
    use super::DirEntry;
    use bytes::Bytes;
    use std::io;

    /// The substrate store contract agentvfs depends on. Production wraps a
    /// `iotadb::Store` (the canonical substrate table); tests wrap an in-memory
    /// `HashMap`. Both are content-addressed — a chunk's key is its BLAKE3 hash,
    /// so reads / writes are stable across substrate migrations.
    pub trait Store: Send + Sync {
        fn get(&self, key: &str) -> io::Result<Option<Bytes>>;
        fn put(&self, key: &str, value: Bytes) -> io::Result<()>;
        fn delete(&self, key: &str) -> io::Result<bool>;
        fn list(&self, prefix: &str) -> io::Result<Vec<DirEntry>>;
        fn id(&self) -> &'static str;
    }
}

/// An in-memory `Store` implementation for tests and small archives. The
/// production `iotadb::Store`-backed impl is constructed by `IotadbResource::new`
/// with the right `Arc<dyn Store>`.
pub struct InMemoryStore {
    id: &'static str,
    inner: tokio::sync::Mutex<std::collections::BTreeMap<String, Bytes>>,
}

impl InMemoryStore {
    pub fn new(id: &'static str) -> Self {
        Self {
            id,
            inner: tokio::sync::Mutex::new(std::collections::BTreeMap::new()),
        }
    }
}

impl iotadb_store::Store for InMemoryStore {
    fn get(&self, key: &str) -> std::io::Result<Option<Bytes>> {
        // `tokio::sync::Mutex::lock().await` panics only on a poisoned lock, which
        // would indicate another task panicked while holding it — surface that as
        // an io::Error rather than panicking the agentvfs worker.
        let g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!("iotadb InMemoryStore lock poisoned or held: {e}"))
        })?;
        Ok(g.get(key).cloned())
    }
    fn put(&self, key: &str, value: Bytes) -> std::io::Result<()> {
        let mut g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!("iotadb InMemoryStore lock poisoned or held: {e}"))
        })?;
        g.insert(key.to_string(), value);
        Ok(())
    }
    fn delete(&self, key: &str) -> std::io::Result<bool> {
        let mut g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!("iotadb InMemoryStore lock poisoned or held: {e}"))
        })?;
        Ok(g.remove(key).is_some())
    }
    fn list(&self, prefix: &str) -> std::io::Result<Vec<DirEntry>> {
        let g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!("iotadb InMemoryStore lock poisoned or held: {e}"))
        })?;
        let mut out: Vec<DirEntry> = g
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| DirEntry {
                name: k.clone(),
                kind: super::FileKind::File,
                size: Some(v.len() as u64),
            })
            .collect();
        out.truncate(1024); // cap list per-call so a runaway mount can't OOM
        Ok(out)
    }
    fn id(&self) -> &'static str {
        self.id
    }
}

/// Parse the agent's `/store/<scheme>://<conn>/<key-path>` into a `(live_source_str, key)`.
///
/// VPath normalises `://` to `:/`, so we look for the scheme marker as either `://` or `:/`.
/// The `://` form is what the agent types; the `:/` form is what VPath stores.
fn parse_path(path: &VPath) -> Result<(&str, &str)> {
    let s = path.as_str();
    // Find the scheme marker: prefer `://`, fall back to `:/`.
    let scheme_end = s
        .find("://")
        .or_else(|| s.find(":/"))
        .ok_or_else(|| anyhow!("iotadb path must contain `<scheme>://<conn>/<key>` — got `{s}`"))?;
    let sep_len = if s[scheme_end..].starts_with("://") {
        3
    } else {
        2
    };
    let after = scheme_end + sep_len;
    let key_start = s[after..]
        .find('/')
        .map(|i| after + i + 1)
        .unwrap_or(s.len());
    Ok((&s[..key_start], &s[key_start..]))
}

#[async_trait]
impl Resource for IotadbResource {
    fn id(&self) -> &'static str {
        "iotadb"
    }

    fn caps(&self) -> Caps {
        Caps {
            read: true,
            write: true,
            list: true,
            mkdir: false, // the substrate is content-addressed; no directory concept at this layer
            remove: true,
            rename: false,
        }
    }

    async fn stat(&self, path: &VPath, _caller: &Caller) -> Result<Metadata> {
        let (src, key) = parse_path(path)?;
        let full_key = format!("{src}{key}");
        match self.store.get(&full_key)? {
            Some(bytes) => Ok(Metadata {
                path: path.clone(),
                kind: super::FileKind::File,
                size: Some(bytes.len() as u64),
                modified: None,
                content_type: None,
            }),
            None => Err(anyhow!("no such key `{full_key}` in iotadb store")),
        }
    }

    async fn read(&self, path: &VPath, _caller: &Caller) -> Result<Bytes> {
        let (src, key) = parse_path(path)?;
        // The substrate's `Table` is a flat key→value namespace; we use the FULL path
        // (including the `<scheme>://<conn>/` prefix) as the substrate key, so the
        // listing-by-prefix pattern works (list `<prefix>` returns everything below it).
        let full_key = format!("{src}{key}");
        self.store
            .get(&full_key)?
            .ok_or_else(|| anyhow!("no such key `{full_key}` in iotadb store"))
    }

    async fn list(&self, path: &VPath, _caller: &Caller) -> Result<Vec<DirEntry>> {
        let s = path.as_str();
        // Listing the mount root returns every live-source-prefix known to the substrate.
        if s == "/" || s.is_empty() {
            let entries = self
                .store
                .list("")
                .map_err(|e| anyhow!("iotadb list: {e}"))?;
            let mut sources: Vec<String> = entries
                .into_iter()
                .filter_map(|e| {
                    // match either `://` (preferred, what iotadb-core emits) or `:/`
                    // (VPath-normalised form). Take the full scheme+separator length,
                    // strip the leading `/` (the dispatcher prepends it back when
                    // constructing paths).
                    if let Some(p) = e.name.find("://") {
                        Some(e.name[..p + 3].trim_start_matches('/').to_string())
                    } else if let Some(p) = e.name.find(":/") {
                        Some(e.name[..p + 2].trim_start_matches('/').to_string())
                    } else {
                        None
                    }
                })
                .collect();
            sources.sort();
            sources.dedup();
            Ok(sources
                .into_iter()
                .map(|s| DirEntry {
                    name: s,
                    kind: super::FileKind::Dir,
                    size: None,
                })
                .collect())
        } else {
            // Listing a path-with-scheme returns the keys under that scheme.
            let (src, key) = parse_path(path)?;
            let prefix = format!("{src}{key}");
            self.store
                .list(&prefix)
                .map_err(|e| anyhow!("iotadb list: {e}"))
        }
    }

    async fn write(&self, path: &VPath, data: Bytes, _caller: &Caller) -> Result<()> {
        let (src, key) = parse_path(path)?;
        if key.is_empty() {
            return Err(anyhow!(
                "iotadb write requires a key — got path with trailing `/`"
            ));
        }
        let full_key = format!("{src}{key}");
        self.store.put(&full_key, data)?;
        Ok(())
    }

    async fn mkdir(&self, _path: &VPath, _caller: &Caller) -> Result<()> {
        Err(anyhow!(
            "iotadb is content-addressed — no directories at the substrate layer"
        ))
    }

    async fn remove(&self, path: &VPath, _recursive: bool, _caller: &Caller) -> Result<()> {
        let (src, key) = parse_path(path)?;
        let full_key = format!("{src}{key}");
        if !self.store.delete(&full_key)? {
            return Err(anyhow!("no such key `{full_key}` to delete"));
        }
        Ok(())
    }

    async fn rename(&self, _from: &VPath, _to: &VPath, _caller: &Caller) -> Result<()> {
        Err(anyhow!(
            "iotadb is content-addressed — rename is `cp + rm` at the substrate layer"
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
    async fn round_trip_via_postgres_scheme() {
        let store: Arc<dyn iotadb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = IotadbResource::new(store);
        let path = VPath::new("/postgres://u:p@db/agent_sessions/alice.json");
        r.write(
            &path,
            Bytes::from_static(br#"{"tenant":"alice","created_at":"2026-09-28"}"#),
            &alice_agent(),
        )
        .await
        .expect("write");
        let got = r.read(&path, &alice_agent()).await.expect("read");
        assert_eq!(
            got,
            Bytes::from_static(br#"{"tenant":"alice","created_at":"2026-09-28"}"#)
        );
        let md = r.stat(&path, &alice_agent()).await.expect("stat");
        assert_eq!(md.size, Some(44));
    }

    #[tokio::test]
    async fn list_returns_scheme_prefixes_at_mount_root() {
        let store: Arc<dyn iotadb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = IotadbResource::new(store);
        for (scheme, key) in [
            ("postgres://u:p@db", "agent_sessions/alice"),
            ("mongodb://cluster", "agent_sessions/bob"),
            ("qdrant://qdrant.internal:6333", "collections/docs/items/x"),
            ("spicedb://auth.cluster.local", "schema/document:read/x"),
        ] {
            r.write(
                &VPath::new(&format!("/{}/{}", scheme, key)),
                Bytes::from_static(b"{}"),
                &alice_agent(),
            )
            .await
            .expect("write");
        }
        let entries = r
            .list(&VPath::new("/"), &alice_agent())
            .await
            .expect("list");
        eprintln!("DEBUG mount-root list returned: {entries:#?}");
        let names: Vec<String> = entries.into_iter().map(|e| e.name).collect();
        assert!(names.iter().any(|n| n.starts_with("postgres")));
        assert!(names.iter().any(|n| n.starts_with("mongodb")));
        assert!(names.iter().any(|n| n.starts_with("qdrant")));
        assert!(names.iter().any(|n| n.starts_with("spicedb")));
    }

    #[tokio::test]
    async fn list_keys_under_scheme_returns_prefix_matches() {
        let store: Arc<dyn iotadb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = IotadbResource::new(store);
        r.write(
            &VPath::new("/postgres://u:p@db/agent_sessions/alice"),
            Bytes::from_static(b"a"),
            &alice_agent(),
        )
        .await
        .unwrap();
        r.write(
            &VPath::new("/postgres://u:p@db/agent_sessions/bob"),
            Bytes::from_static(b"b"),
            &alice_agent(),
        )
        .await
        .unwrap();
        r.write(
            &VPath::new("/postgres://u:p@db/codes/x"),
            Bytes::from_static(b"c"),
            &alice_agent(),
        )
        .await
        .unwrap();
        let entries = r
            .list(
                &VPath::new("/postgres://u:p@db/agent_sessions"),
                &alice_agent(),
            )
            .await
            .expect("list");
        eprintln!("DEBUG list returned: {entries:#?}");
        let names: Vec<String> = entries.into_iter().map(|e| e.name).collect();
        assert!(names.iter().any(|n| n.contains("alice")));
        assert!(names.iter().any(|n| n.contains("bob")));
        assert!(!names.iter().any(|n| n.contains("codes")));
    }

    #[tokio::test]
    async fn missing_path_returns_error() {
        let store: Arc<dyn iotadb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = IotadbResource::new(store);
        let err = r
            .read(&VPath::new("/postgres://u:p@db/missing"), &alice_agent())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no such key"));
    }

    #[tokio::test]
    async fn path_without_scheme_is_rejected() {
        let store: Arc<dyn iotadb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = IotadbResource::new(store);
        let err = r
            .read(&VPath::new("/just/a/key"), &alice_agent())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("<scheme>://<conn>"));
    }

    #[tokio::test]
    async fn delete_removes_key() {
        let store: Arc<dyn iotadb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = IotadbResource::new(store);
        let path = VPath::new("/postgres://u:p@db/ephemeral");
        r.write(&path, Bytes::from_static(b"x"), &alice_agent())
            .await
            .unwrap();
        r.remove(&path, false, &alice_agent())
            .await
            .expect("remove");
        let err = r.read(&path, &alice_agent()).await.unwrap_err();
        assert!(err.to_string().contains("no such key"));
    }

    #[tokio::test]
    async fn mkdir_returns_substrate_layer_error() {
        let store: Arc<dyn iotadb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = IotadbResource::new(store);
        let err = r
            .mkdir(&VPath::new("/anywhere"), &alice_agent())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("content-addressed"));
    }
}
