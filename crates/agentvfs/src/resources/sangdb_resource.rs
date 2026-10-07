//! Experimental store-shaped resource backed by an agentvfs-defined `Store` trait.
//!
//! The tests use `InMemoryStore`. This module does not call sangdb's `LiveSource`
//! or implement a production sangdb adapter; no backend interoperability is verified.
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
//! This is a prototype key format only: scheme-labelled keys are passed to the
//! caller-supplied store, not dispatched to any upstream database. Do not put
//! connection strings or credentials in virtual paths; `VPath` normalizes `://`.
//!
//! An upstream-backed mount and credential-safe path model remain to be implemented.

use super::{Caller, Caps, DirEntry, Metadata, Resource, Result, VPath};
use anyhow::anyhow;
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::Arc;

/// VFS adapter for a caller-supplied, agentvfs-defined store implementation.
/// No production sangdb implementation is supplied here.
pub struct SangdbResource {
    store: Arc<dyn sangdb_store::Store>,
}

impl SangdbResource {
    /// Wrap a caller-supplied `sangdb_store::Store` implementation.
    pub fn new(store: Arc<dyn sangdb_store::Store>) -> Self {
        Self { store }
    }
}

/// Agentvfs-local synchronous store trait. Not the upstream sangdb `Store`.
pub mod sangdb_store {
    use super::DirEntry;
    use bytes::Bytes;
    use std::io;

    /// Interface for a caller-provided key/value store. The test double is
    /// an in-memory map; keys are not validated as content hashes.
    pub trait Store: Send + Sync {
        fn get(&self, key: &str) -> io::Result<Option<Bytes>>;
        fn put(&self, key: &str, value: Bytes) -> io::Result<()>;
        fn delete(&self, key: &str) -> io::Result<bool>;
        fn list(&self, prefix: &str) -> io::Result<Vec<DirEntry>>;
        fn id(&self) -> &'static str;
    }
}

/// In-memory test double; not a sangdb backend.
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

impl sangdb_store::Store for InMemoryStore {
    fn get(&self, key: &str) -> std::io::Result<Option<Bytes>> {
        // `tokio::sync::Mutex::lock().await` panics only on a poisoned lock, which
        // would indicate another task panicked while holding it — surface that as
        // an io::Error rather than panicking the agentvfs worker.
        let g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!("sangdb InMemoryStore lock poisoned or held: {e}"))
        })?;
        Ok(g.get(key).cloned())
    }
    fn put(&self, key: &str, value: Bytes) -> std::io::Result<()> {
        let mut g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!("sangdb InMemoryStore lock poisoned or held: {e}"))
        })?;
        g.insert(key.to_string(), value);
        Ok(())
    }
    fn delete(&self, key: &str) -> std::io::Result<bool> {
        let mut g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!("sangdb InMemoryStore lock poisoned or held: {e}"))
        })?;
        Ok(g.remove(key).is_some())
    }
    fn list(&self, prefix: &str) -> std::io::Result<Vec<DirEntry>> {
        let g = self.inner.try_lock().map_err(|e| {
            std::io::Error::other(format!("sangdb InMemoryStore lock poisoned or held: {e}"))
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
        .ok_or_else(|| {
            anyhow!("sangdb path must contain `<scheme>://<conn>/<key>` — got `{s}`")
        })?;
    let sep_len = if s[scheme_end..].starts_with("://") { 3 } else { 2 };
    let after = scheme_end + sep_len;
    let key_start = s[after..]
        .find('/')
        .map(|i| after + i + 1)
        .unwrap_or(s.len());
    Ok((&s[..key_start], &s[key_start..]))
}

#[async_trait]
impl Resource for SangdbResource {
    fn id(&self) -> &'static str {
        "sangdb"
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
            None => Err(anyhow!("no such key `{full_key}` in sangdb store")),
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
            .ok_or_else(|| anyhow!("no such key `{full_key}` in sangdb store"))
    }

    async fn list(&self, path: &VPath, _caller: &Caller) -> Result<Vec<DirEntry>> {
        let s = path.as_str();
        // Listing the mount root returns every live-source-prefix known to the substrate.
        if s == "/" || s.is_empty() {
            let entries = self.store.list("").map_err(|e| anyhow!("sangdb list: {e}"))?;
            let mut sources: Vec<String> = entries
                .into_iter()
                .filter_map(|e| {
                    // match either `://` (preferred, what sangdb-core emits) or `:/`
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
            self.store.list(&prefix).map_err(|e| anyhow!("sangdb list: {e}"))
        }
    }

    async fn write(&self, path: &VPath, data: Bytes, _caller: &Caller) -> Result<()> {
        let (src, key) = parse_path(path)?;
        if key.is_empty() {
            return Err(anyhow!("sangdb write requires a key — got path with trailing `/`"));
        }
        let full_key = format!("{src}{key}");
        self.store.put(&full_key, data)?;
        Ok(())
    }

    async fn mkdir(&self, _path: &VPath, _caller: &Caller) -> Result<()> {
        Err(anyhow!("sangdb is content-addressed — no directories at the substrate layer"))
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
        Err(anyhow!("sangdb is content-addressed — rename is `cp + rm` at the substrate layer"))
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
        let store: Arc<dyn sangdb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = SangdbResource::new(store);
        let path = VPath::new("/postgres://u:p@db/agent_sessions/alice.json");
        r.write(
            &path,
            Bytes::from_static(br#"{"tenant":"alice","created_at":"2026-09-28"}"#),
            &alice_agent(),
        )
        .await
        .expect("write");
        let got = r.read(&path, &alice_agent()).await.expect("read");
        assert_eq!(got, Bytes::from_static(br#"{"tenant":"alice","created_at":"2026-09-28"}"#));
        let md = r.stat(&path, &alice_agent()).await.expect("stat");
        assert_eq!(md.size, Some(44));
    }

    #[tokio::test]
    async fn list_returns_scheme_prefixes_at_mount_root() {
        let store: Arc<dyn sangdb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = SangdbResource::new(store);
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
        let entries = r.list(&VPath::new("/"), &alice_agent()).await.expect("list");
        eprintln!("DEBUG mount-root list returned: {entries:#?}");
        let names: Vec<String> = entries.into_iter().map(|e| e.name).collect();
        assert!(names.iter().any(|n| n.starts_with("postgres")));
        assert!(names.iter().any(|n| n.starts_with("mongodb")));
        assert!(names.iter().any(|n| n.starts_with("qdrant")));
        assert!(names.iter().any(|n| n.starts_with("spicedb")));
    }

    #[tokio::test]
    async fn list_keys_under_scheme_returns_prefix_matches() {
        let store: Arc<dyn sangdb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = SangdbResource::new(store);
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
        let store: Arc<dyn sangdb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = SangdbResource::new(store);
        let err = r
            .read(
                &VPath::new("/postgres://u:p@db/missing"),
                &alice_agent(),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no such key"));
    }

    #[tokio::test]
    async fn path_without_scheme_is_rejected() {
        let store: Arc<dyn sangdb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = SangdbResource::new(store);
        let err = r
            .read(&VPath::new("/just/a/key"), &alice_agent())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("<scheme>://<conn>"));
    }

    #[tokio::test]
    async fn delete_removes_key() {
        let store: Arc<dyn sangdb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = SangdbResource::new(store);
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
        let store: Arc<dyn sangdb_store::Store> = Arc::new(InMemoryStore::new("test"));
        let r = SangdbResource::new(store);
        let err = r
            .mkdir(&VPath::new("/anywhere"), &alice_agent())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("content-addressed"));
    }
}
