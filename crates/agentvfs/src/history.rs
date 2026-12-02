//! Logical VFS restore points. These are not host filesystem images.
//!
//! Bytes and empty directories are preserved; host metadata, Git's index and live database
//! consistency are not. Callers must quiesce writers across a seal/rewind. Durable storage is
//! supplied by the caller (see `native`); this module is not another object store.
use crate::{resources::RamResource, Caller, Resource, Result, VPath, Workspace};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

/// Relative, canonical paths rooted at `/`. A directory is `None`, a file is `Some(bytes)`.
pub type LogicalTree = BTreeMap<VPath, Option<Vec<u8>>>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapturePolicy {
    /// Resource-relative subtrees not to read. Git ignores are NOT implicitly exclusions.
    pub exclude: Vec<VPath>,
    /// Host metadata fidelity is not available through the Resource contract. Requests refuse.
    pub require_host_metadata: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Image {
    format: String,
    principal: (Option<String>, Option<String>),
    mount: VPath,
    policy: CapturePolicy,
    boundaries: Vec<VPath>,
    tree: LogicalTree,
}

/// Immutable, content-identified logical restore point. Deserialization must use `decode`.
#[derive(Debug, Clone)]
pub struct SealedSnapshot {
    id: String,
    image: Image,
}

impl SealedSnapshot {
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn mount(&self) -> &VPath {
        &self.image.mount
    }
    pub fn files(&self) -> usize {
        self.image.tree.values().filter(|v| v.is_some()).count()
    }
    pub fn bytes(&self) -> usize {
        self.image.tree.values().flatten().map(Vec::len).sum()
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&self.image)?)
    }
    /// Check identity and all paths before accepting an archive from durable storage.
    pub fn decode(expected_id: &str, bytes: &[u8]) -> Result<Self> {
        let image: Image = serde_json::from_slice(bytes)?;
        validate(&image)?;
        let snapshot = Self::from_image(image)?;
        anyhow::ensure!(snapshot.id == expected_id, "snapshot identity mismatch");
        Ok(snapshot)
    }
    fn from_image(image: Image) -> Result<Self> {
        validate(&image)?;
        let bytes = serde_json::to_vec(&image)?;
        Ok(Self {
            id: blake3::hash(&bytes).to_hex().to_string(),
            image,
        })
    }
    async fn resource(&self, caller: &Caller) -> Result<Arc<dyn Resource>> {
        let ram = Arc::new(RamResource::new());
        for (path, data) in &self.image.tree {
            if let Some(data) = data {
                ram.write(path, data.clone().into(), caller).await?;
            } else {
                ram.mkdir(path, caller).await?;
            }
        }
        Ok(ram)
    }
}

pub(crate) fn under(path: &VPath, root: &VPath) -> bool {
    root.is_root() || path == root || path.as_str().starts_with(&format!("{}/", root.as_str()))
}

pub(crate) fn excluded(path: &VPath, exclusions: &[VPath]) -> bool {
    exclusions.iter().any(|root| under(path, root))
}

fn canonical(path: &VPath) -> bool {
    VPath::new(path.as_str()) == *path
}

fn validate(image: &Image) -> Result<()> {
    anyhow::ensure!(
        image.format == "agentvfs-logical-v1",
        "unknown snapshot format"
    );
    anyhow::ensure!(canonical(&image.mount), "noncanonical mount");
    anyhow::ensure!(
        !image.policy.require_host_metadata,
        "host metadata fidelity unavailable"
    );
    let exclusions: Vec<_> = image
        .policy
        .exclude
        .iter()
        .chain(&image.boundaries)
        .cloned()
        .collect();
    anyhow::ensure!(
        exclusions.iter().all(|p| canonical(p) && !p.is_root()),
        "invalid exclusion"
    );
    anyhow::ensure!(
        image.tree.get(&VPath::new("/")) == Some(&None),
        "missing directory root"
    );
    for path in image.tree.keys() {
        anyhow::ensure!(
            canonical(path) && !excluded(path, &exclusions),
            "invalid or excluded snapshot path"
        );
        if let Some((parent, _)) = path.split_last() {
            anyhow::ensure!(
                image.tree.get(&parent) == Some(&None),
                "missing directory parent"
            );
        }
    }
    Ok(())
}

impl Workspace {
    /// Capture exactly one explicitly mounted scratch resource, excluding every nested mount.
    /// Only resources implementing the logical capture contract participate; remote/managed
    /// resources refuse by default. Dirty and ignored files are ordinary bytes here.
    pub async fn seal(&self, at: &VPath, policy: &CapturePolicy) -> Result<SealedSnapshot> {
        anyhow::ensure!(
            !policy.require_host_metadata,
            "host metadata fidelity unavailable"
        );
        anyhow::ensure!(
            policy.exclude.iter().all(|p| canonical(p) && !p.is_root()),
            "invalid exclusion"
        );
        let resource = self
            .mounts
            .get(at)
            .ok_or_else(|| anyhow::anyhow!("seal requires an exact mountpoint"))?;
        anyhow::ensure!(
            resource.snapshotable(),
            "mount is outside the capture boundary"
        );
        let boundaries: Vec<_> = self
            .mounts
            .keys()
            .filter(|p| *p != at && under(p, at))
            .map(|p| {
                if at.is_root() {
                    p.clone()
                } else {
                    VPath::new(p.as_str().strip_prefix(at.as_str()).unwrap_or("/"))
                }
            })
            .collect();
        let mut policy = policy.clone();
        policy.exclude.sort();
        policy.exclude.dedup();
        let exclusions: Vec<_> = policy.exclude.iter().chain(&boundaries).cloned().collect();
        let tree = resource.capture_logical(&exclusions, &self.caller).await?;
        SealedSnapshot::from_image(Image {
            format: "agentvfs-logical-v1".into(),
            principal: (self.caller.subject.clone(), self.caller.tenant.clone()),
            mount: at.clone(),
            policy,
            boundaries,
            tree,
        })
    }

    /// Fork captured state into independent RAM. No uncaptured mounts or their grants are copied.
    /// The caller and command registry are retained; no host worktree or Git branch is created.
    pub async fn fork_snapshot(&self, snapshot: &SealedSnapshot) -> Result<Self> {
        // Possessing snapshot bytes does not grant access to a different caller's mount.
        let current = self
            .seal(&snapshot.image.mount, &snapshot.image.policy)
            .await?;
        anyhow::ensure!(
            current.image.principal == snapshot.image.principal,
            "snapshot principal mismatch"
        );
        anyhow::ensure!(
            current.image.boundaries == snapshot.image.boundaries,
            "capture boundary changed"
        );
        let resource = snapshot.resource(&self.caller).await?;
        Ok(Self {
            mounts: BTreeMap::from([(snapshot.image.mount.clone(), resource)]),
            commands: self.commands.clone(),
            caller: self.caller.clone(),
        })
    }

    /// Atomically replace this VFS mount with restored RAM after checking the current identity.
    /// Returns the pre-rewind seal. Existing host files are NEVER modified. Nested managed mounts
    /// remain mounted. Explicit local exclusions currently refuse, rather than erase excluded state.
    /// Requires exclusive `&mut Workspace`; callers must also quiesce external Resource writers.
    pub async fn rewind(
        &mut self,
        snapshot: &SealedSnapshot,
        expected_current: &str,
    ) -> Result<SealedSnapshot> {
        anyhow::ensure!(
            snapshot.image.policy.exclude.is_empty(),
            "rewind with local exclusions is not supported"
        );
        let before = self
            .seal(&snapshot.image.mount, &snapshot.image.policy)
            .await?;
        anyhow::ensure!(
            before.id() == expected_current,
            "workspace changed since expected seal"
        );
        anyhow::ensure!(
            before.image.principal == snapshot.image.principal,
            "snapshot principal mismatch"
        );
        anyhow::ensure!(
            before.image.boundaries == snapshot.image.boundaries,
            "capture boundary changed"
        );
        let replacement = snapshot.resource(&self.caller).await?;
        self.mounts
            .insert(snapshot.image.mount.clone(), replacement);
        Ok(before)
    }
}

/// Native iotaDB adapter: versioned manifests and file bytes live in the caller's Lorelake.
/// The caller owns durable flush/transaction and Telos task/tenant/ref authority.
#[cfg(feature = "native-history")]
pub mod native {
    /// Policy-selected durable disk overlay recovery; distinct from logical RAM rewind.
    #[cfg(all(feature = "disk", unix))]
    pub mod recovery;

    use super::{Result, SealedSnapshot};
    use iotadb_native::{codeface, Lorelake, Note};
    use serde::{Deserialize, Serialize};

    /// Compare the caller's expected ref while holding exclusive access to the lake, then commit.
    /// This does not claim fsync; persist the lake through its existing durable owner before ack.
    pub fn commit(
        lake: &mut Lorelake,
        ref_name: &str,
        expected: Option<&str>,
        snapshot: &SealedSnapshot,
    ) -> Result<String> {
        anyhow::ensure!(
            lake.resolve_ref(ref_name).as_deref() == expected,
            "snapshot ref changed"
        );
        let encoded = snapshot.encode()?;
        let file = [("snapshot.json", encoded.as_slice())];
        let commit = codeface::commit_paths(lake, ref_name, &file, Note::new(snapshot.id()))?;
        commit
            .map(|c| c.version)
            .or_else(|| lake.resolve_ref(ref_name))
            .ok_or_else(|| anyhow::anyhow!("snapshot commit has no version"))
    }
    pub fn load(lake: &Lorelake, version: &str, expected_id: &str) -> Result<SealedSnapshot> {
        let bytes = read_path(lake, version, "snapshot.json")?;
        SealedSnapshot::decode(expected_id, &bytes)
    }

    // At the pinned revision codeface::read_blob calls get_chunk_bytes (resident-only).
    // load_from_dir deliberately leaves chunks disk-backed. Resolve the codeface entry once,
    // then use Lorelake's verified, disk-aware reader; never eagerly hydrate the whole lake.
    fn read_path(lake: &Lorelake, version: &str, path: &str) -> Result<Vec<u8>> {
        let tree = codeface::tree_at(lake, version)?;
        let entry = tree
            .get(path)
            .ok_or_else(|| anyhow::anyhow!("snapshot path missing"))?;
        let mut bytes = Vec::new();
        anyhow::ensure!(
            lake.read_chunk_into(&entry.blob, &mut bytes),
            "snapshot chunk unavailable or corrupt"
        );
        Ok(bytes)
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct PersistedSnapshot {
        pub operation_id: String,
        pub ref_name: String,
        pub parent: Option<String>,
        pub snapshot_id: String,
        pub version: String,
    }

    /// An exclusive session on an existing native lake directory. Every cooperating process
    /// takes the same advisory lock before loading, comparing refs, sealing and acknowledging.
    /// Other iotaDB writers must use the same ownership boundary; this is not distributed CAS.
    pub struct DurableHistory {
        dir: std::path::PathBuf,
        _lock: std::fs::File,
        lake: Lorelake,
    }

    impl DurableHistory {
        pub fn open(dir: &std::path::Path) -> Result<Self> {
            std::fs::create_dir_all(dir)?;
            let lock = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(dir.join(".agentvfs-history.lock"))?;
            fs2::FileExt::lock_exclusive(&lock)?;
            let lake = iotadb_native::load_from_dir(64, 256, 1024, dir)?
                .unwrap_or_else(|| Lorelake::new(64, 256, 1024));
            Ok(Self {
                dir: dir.to_owned(),
                _lock: lock,
                lake,
            })
        }
        pub fn head(&self, name: &str) -> Option<String> {
            self.lake.resolve_ref(name)
        }
        fn operation_ref(ref_name: &str, operation_id: &str) -> String {
            let key = serde_json::to_vec(&(ref_name, operation_id)).unwrap_or_default();
            format!("agentvfs-operations/{}", blake3::hash(&key).to_hex())
        }
        /// Query a durable operation outcome without replaying filesystem work.
        pub fn operation(
            &self,
            ref_name: &str,
            operation_id: &str,
        ) -> Result<Option<PersistedSnapshot>> {
            let Some(version) = self
                .lake
                .resolve_ref(&Self::operation_ref(ref_name, operation_id))
            else {
                return Ok(None);
            };
            let bytes = read_path(&self.lake, &version, "receipt.json")?;
            let mut receipt: PersistedSnapshot = serde_json::from_slice(&bytes)?;
            receipt.version = version;
            anyhow::ensure!(
                receipt.ref_name == ref_name && receipt.operation_id == operation_id,
                "operation identity mismatch"
            );
            // Recovery must not acknowledge a receipt whose captured bytes are unavailable.
            let _ = self.load(&receipt.version, &receipt.snapshot_id)?;
            Ok(Some(receipt))
        }
        /// Idempotent, expected-ref commit followed by native durable seal. Never acknowledges
        /// a ref skipped by iotaDB because the on-disk lake was ahead or divergent.
        pub fn commit(
            &mut self,
            ref_name: &str,
            expected: Option<&str>,
            operation_id: &str,
            snapshot: &SealedSnapshot,
        ) -> Result<PersistedSnapshot> {
            anyhow::ensure!(
                !operation_id.is_empty() && !ref_name.starts_with("agentvfs-operations/"),
                "invalid operation/ref"
            );
            if let Some(receipt) = self.operation(ref_name, operation_id)? {
                anyhow::ensure!(
                    receipt.snapshot_id == snapshot.id() && receipt.parent.as_deref() == expected,
                    "operation id reused with different input"
                );
                return Ok(receipt);
            }
            anyhow::ensure!(
                self.head(ref_name).as_deref() == expected,
                "snapshot ref changed"
            );
            let mut receipt = PersistedSnapshot {
                operation_id: operation_id.into(),
                ref_name: ref_name.into(),
                parent: expected.map(str::to_owned),
                snapshot_id: snapshot.id().into(),
                version: String::new(),
            };
            let encoded = snapshot.encode()?;
            let receipt_bytes = serde_json::to_vec(&receipt)?;
            // Stage in a native lake clone, so failed persistence never advances our in-memory head.
            let mut staged = self.lake.clone();
            let commit = codeface::commit_paths(
                &mut staged,
                ref_name,
                &[
                    ("snapshot.json", &encoded),
                    ("receipt.json", &receipt_bytes),
                ],
                Note::new(snapshot.id()),
            )?
            .ok_or_else(|| anyhow::anyhow!("empty snapshot operation"))?;
            receipt.version = commit.version;
            anyhow::ensure!(
                staged.fork_ref(
                    &Self::operation_ref(ref_name, operation_id),
                    &receipt.version
                ),
                "cannot record operation ref"
            );
            let report = iotadb_native::seal_to_dir(&staged, &self.dir)?;
            anyhow::ensure!(
                report.refs_behind == 0 && report.refs_diverged.is_empty(),
                "native seal refused divergent refs; reopen before retry"
            );
            self.lake = staged;
            Ok(receipt)
        }
        pub fn load(&self, version: &str, expected_id: &str) -> Result<SealedSnapshot> {
            load(&self.lake, version, expected_id)
        }
    }
}
