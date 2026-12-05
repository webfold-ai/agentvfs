//! Restartable, selected-path disk overlay. No deletions, full-worktree or metadata guarantee.
//! Writers must be quiescent; path checks do not defend against hostile concurrent renames.
use super::{read_path, DurableHistory};
use crate::history::{canonical, under, LogicalTree, SealedSnapshot};
use crate::{Result, VPath, Workspace};
use iotadb_native::{codeface, Note};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskRecoveryRequest {
    pub operation_id: String,
    pub target_version: String,
    pub snapshot_id: String,
    /// Required on first prepare, retained unchanged when resuming the same operation.
    pub expected_current_id: String,
    /// Explicit Resource-relative files/subtrees. Unnamed paths are never removed or written.
    pub paths: Vec<VPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskRecoveryReceipt {
    pub semantics: String,
    pub operation_id: String,
    pub target_version: String,
    pub snapshot_id: String,
    pub preimage_version: String,
    pub preimage_id: String,
    pub files: usize,
    pub bytes: usize,
    pub selected_paths: Vec<VPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskRecoveryStatus {
    pub complete: bool,
    pub receipt: DiskRecoveryReceipt,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskRecoveryPreview {
    pub current_id: String,
    pub files_to_write: Vec<VPath>,
    pub changed_files: Vec<VPath>,
    pub new_directories: Vec<VPath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct RootIdentity {
    path: PathBuf,
    device: u64,
    inode: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Plan {
    format: String,
    request: DiskRecoveryRequest,
    root: RootIdentity,
    receipt: DiskRecoveryReceipt,
    complete: bool,
}

struct CheckedSelection {
    root: RootIdentity,
    key: String,
    name: String,
    tree: LogicalTree,
    current: SealedSnapshot,
}

fn identity(root: &Path) -> Result<RootIdentity> {
    let root = std::path::absolute(root)?;
    for ancestor in root.ancestors() {
        let metadata = fs::symlink_metadata(ancestor)?;
        anyhow::ensure!(
            metadata.is_dir() && !metadata.file_type().is_symlink(),
            "recovery root contains a symlink or non-directory"
        );
    }
    let canonical = fs::canonicalize(root)?;
    let metadata = fs::metadata(&canonical)?;
    Ok(RootIdentity {
        path: canonical,
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

fn selected(snapshot: &SealedSnapshot, paths: &[VPath]) -> Result<LogicalTree> {
    anyhow::ensure!(!paths.is_empty(), "disk recovery requires explicit paths");
    for path in paths {
        anyhow::ensure!(
            canonical(path) && snapshot.image.tree.contains_key(path),
            "selected path is absent, excluded or noncanonical"
        );
    }
    let mut tree: LogicalTree = snapshot
        .image
        .tree
        .iter()
        .filter(|(p, _)| paths.iter().any(|root| under(p, root)))
        .map(|(p, bytes)| (p.clone(), bytes.clone()))
        .collect();
    for path in tree.keys().cloned().collect::<Vec<_>>() {
        let mut path = path;
        while let Some((parent, _)) = path.split_last() {
            tree.entry(parent.clone()).or_insert(None);
            path = parent;
        }
    }
    Ok(tree)
}

fn regular_or_directory(path: &Path, directory: bool) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            anyhow::ensure!(!meta.file_type().is_symlink(), "recovery refuses symlinks");
            if directory {
                anyhow::ensure!(meta.is_dir(), "directory path has a different node type");
            } else {
                anyhow::ensure!(
                    meta.is_file() && meta.nlink() == 1,
                    "file path is special or hard-linked"
                );
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn temporary(path: &Path, operation_key: &str) -> Result<PathBuf> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("missing recovery parent"))?;
    let key = blake3::hash(path.as_os_str().as_encoded_bytes());
    Ok(parent.join(format!(
        ".agentvfs-recovery-{operation_key}-{}",
        key.to_hex()
    )))
}

fn preflight(root: &Path, tree: &LogicalTree, operation_key: &str, resumed: bool) -> Result<()> {
    for (path, bytes) in tree {
        let target = root.join(path.as_str().trim_start_matches('/'));
        regular_or_directory(&target, bytes.is_none())?;
        if bytes.is_some() {
            let temporary = temporary(&target, operation_key)?;
            if temporary.symlink_metadata().is_ok() {
                anyhow::ensure!(resumed, "reserved recovery temporary path already exists");
                regular_or_directory(&temporary, false)?;
            }
        }
    }
    Ok(())
}

fn validate_fresh_selection(
    root: &RootIdentity,
    key: &str,
    tree: &LogicalTree,
    current: &SealedSnapshot,
    request: &DiskRecoveryRequest,
) -> Result<()> {
    anyhow::ensure!(
        current.id() == request.expected_current_id,
        "disk changed since expected seal"
    );
    preflight(&root.path, tree, key, false)
}

fn apply(
    root: &RootIdentity,
    tree: &LogicalTree,
    operation_key: &str,
    observer: &mut impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let mut files = 0;
    for (path, bytes) in tree {
        anyhow::ensure!(
            identity(&root.path)? == *root,
            "recovery root identity changed"
        );
        let target = root.path.join(path.as_str().trim_start_matches('/'));
        regular_or_directory(&target, bytes.is_none())?;
        if let Some(bytes) = bytes {
            let parent = target
                .parent()
                .ok_or_else(|| anyhow::anyhow!("missing parent"))?;
            // Every parent is a preceding directory entry, checked again before the write.
            let mut ancestor = parent;
            while ancestor.starts_with(&root.path) {
                regular_or_directory(ancestor, true)?;
                if ancestor == root.path {
                    break;
                }
                ancestor = ancestor
                    .parent()
                    .ok_or_else(|| anyhow::anyhow!("missing ancestor"))?;
            }
            let temporary = temporary(&target, operation_key)?;
            // A prior prepared operation may have died mid-write. It owns this reserved path;
            // recreate only after refusing symlink/hardlink substitution, never follow it.
            if temporary.symlink_metadata().is_ok() {
                regular_or_directory(&temporary, false)?;
                fs::remove_file(&temporary)?;
            }
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&temporary)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            fs::rename(&temporary, &target)?;
            File::open(parent)?.sync_all()?;
            files += 1;
            observer(files)?;
        } else if !target.exists() {
            fs::create_dir(&target)?;
            File::open(&target)?.sync_all()?;
            File::open(
                target
                    .parent()
                    .ok_or_else(|| anyhow::anyhow!("missing directory parent"))?,
            )?
            .sync_all()?;
        }
    }
    // Verify all selected bytes, not just the last write, before recording completion.
    for (path, bytes) in tree {
        let target = root.path.join(path.as_str().trim_start_matches('/'));
        regular_or_directory(&target, bytes.is_none())?;
        if let Some(bytes) = bytes {
            anyhow::ensure!(
                fs::read(target)? == *bytes,
                "restored file verification failed"
            );
        }
    }
    File::open(&root.path)?.sync_all()?;
    Ok(())
}

impl DurableHistory {
    fn recovery_plan(&self, name: &str) -> Result<Option<Plan>> {
        let Some(version) = self.head(name) else {
            return Ok(None);
        };
        let bytes = read_path(&self.lake, &version, "plan.json")?;
        let plan: Plan = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(
            plan.format == "agentvfs-disk-overlay-v1",
            "unsupported recovery plan"
        );
        Ok(Some(plan))
    }
    fn persist_recovery_plan(&mut self, name: &str, plan: &Plan) -> Result<()> {
        let mut staged = self.lake.clone();
        let bytes = serde_json::to_vec(plan)?;
        let _ = codeface::commit_paths(
            &mut staged,
            name,
            &[("plan.json", bytes.as_slice())],
            Note::new("disk overlay recovery"),
        )?;
        let report = iotadb_native::seal_to_dir(&staged, &self.dir)?;
        anyhow::ensure!(
            report.refs_behind == 0 && report.refs_diverged.is_empty(),
            "native recovery seal refused refs; reopen before retry"
        );
        self.lake = staged;
        Ok(())
    }

    /// Query durable prepared/completed state without replaying host writes. Reauthorize the
    /// current mount/caller; completion is historical, not a claim that later edits did not occur.
    pub async fn disk_recovery_status(
        &self,
        workspace: &Workspace,
        mount: &VPath,
        operation_id: &str,
    ) -> Result<Option<DiskRecoveryStatus>> {
        let resource = workspace
            .mounts
            .get(mount)
            .ok_or_else(|| anyhow::anyhow!("exact recovery mount required"))?;
        anyhow::ensure!(resource.snapshotable(), "mount is outside recovery policy");
        let root = identity(
            resource
                .disk_recovery_root()
                .ok_or_else(|| anyhow::anyhow!("disk recovery unavailable"))?,
        )?;
        let key = blake3::hash(&serde_json::to_vec(&(&root, operation_id))?)
            .to_hex()
            .to_string();
        let Some(plan) = self.recovery_plan(&format!("agentvfs-host-recovery/{key}"))? else {
            return Ok(None);
        };
        anyhow::ensure!(
            plan.root == root && plan.request.operation_id == operation_id,
            "recovery identity mismatch"
        );
        let snapshot = self.load(&plan.request.target_version, &plan.request.snapshot_id)?;
        let current = workspace.seal(mount, &snapshot.image.policy).await?;
        anyhow::ensure!(
            current.image.principal == snapshot.image.principal
                && current.image.boundaries == snapshot.image.boundaries
                && snapshot.mount() == mount,
            "recovery principal or boundary mismatch"
        );
        let _ = self.load(&plan.receipt.preimage_version, &plan.receipt.preimage_id)?;
        Ok(Some(DiskRecoveryStatus {
            complete: plan.complete,
            receipt: plan.receipt,
        }))
    }

    async fn check_selection(
        &self,
        workspace: &Workspace,
        request: &DiskRecoveryRequest,
    ) -> Result<CheckedSelection> {
        anyhow::ensure!(
            !request.operation_id.is_empty(),
            "empty recovery operation id"
        );
        let snapshot = self.load(&request.target_version, &request.snapshot_id)?;
        let resource = workspace
            .mounts
            .get(snapshot.mount())
            .ok_or_else(|| anyhow::anyhow!("recovery requires an exact authorized mount"))?;
        anyhow::ensure!(resource.snapshotable(), "mount is outside recovery policy");
        let root =
            identity(resource.disk_recovery_root().ok_or_else(|| {
                anyhow::anyhow!("mount does not support persistent disk recovery")
            })?)?;
        let lake = fs::canonicalize(&self.dir)?;
        anyhow::ensure!(
            !lake.starts_with(&root.path) && !root.path.starts_with(&lake),
            "lake and recovery root must be disjoint"
        );
        let key = blake3::hash(&serde_json::to_vec(&(&root, &request.operation_id))?)
            .to_hex()
            .to_string();
        let name = format!("agentvfs-host-recovery/{key}");
        let tree = selected(&snapshot, &request.paths)?;
        let current = workspace
            .seal(snapshot.mount(), &snapshot.image.policy)
            .await?;
        anyhow::ensure!(
            current.image.principal == snapshot.image.principal
                && current.image.boundaries == snapshot.image.boundaries,
            "recovery principal or mount boundary changed"
        );
        Ok(CheckedSelection {
            root,
            key,
            name,
            tree,
            current,
        })
    }

    /// Inspect a fresh overlay request without writing a preimage, receipt or workspace file.
    /// The write operation rechecks the current seal before preparing the overlay.
    pub async fn preview_disk_recovery(
        &self,
        workspace: &Workspace,
        request: &DiskRecoveryRequest,
    ) -> Result<DiskRecoveryPreview> {
        let CheckedSelection {
            root,
            key,
            name,
            tree,
            current,
        } = self.check_selection(workspace, request).await?;
        anyhow::ensure!(
            self.recovery_plan(&name)?.is_none(),
            "recovery already prepared or completed; query its status"
        );
        validate_fresh_selection(&root, &key, &tree, &current, request)?;
        let mut preview = DiskRecoveryPreview {
            current_id: current.id().into(),
            files_to_write: Vec::new(),
            changed_files: Vec::new(),
            new_directories: Vec::new(),
        };
        for (path, restored) in tree {
            let changed = current.image.tree.get(&path) != Some(&restored);
            if restored.is_some() {
                if changed {
                    preview.changed_files.push(path.clone());
                }
                preview.files_to_write.push(path);
            } else if changed {
                preview.new_directories.push(path);
            }
        }
        Ok(preview)
    }

    /// Recover only selected paths into the currently authorized DiskResource. Extra and
    /// excluded files remain untouched; this is a persistent overlay, NOT full-tree rewind.
    /// A prepared journal resumes after interruption. A completed replay returns its receipt
    /// without overwriting subsequent edits. Telos must hold the external task/tenant fence.
    pub async fn recover_disk(
        &mut self,
        workspace: &Workspace,
        request: &DiskRecoveryRequest,
    ) -> Result<DiskRecoveryReceipt> {
        self.recover_disk_observed(workspace, request, |_| Ok(()))
            .await
    }

    /// As `recover_disk`, with a trusted progress observer after each fsync+rename. An observer
    /// failure leaves a durable pending operation; retry the exact request to resume.
    pub async fn recover_disk_observed(
        &mut self,
        workspace: &Workspace,
        request: &DiskRecoveryRequest,
        mut observer: impl FnMut(usize) -> Result<()>,
    ) -> Result<DiskRecoveryReceipt> {
        let CheckedSelection {
            root,
            key,
            name,
            tree,
            current,
        } = self.check_selection(workspace, request).await?;
        let mut plan = if let Some(plan) = self.recovery_plan(&name)? {
            anyhow::ensure!(
                plan.request == *request && plan.root == root,
                "operation id reused with different recovery input or root"
            );
            if plan.complete {
                return Ok(plan.receipt);
            }
            // A writer may have edited this mount while the recovery process was down.
            // Check the whole selection before resuming any write. Each path may
            // still have its original value or already have its restored value.
            let preimage = self.load(&plan.receipt.preimage_version, &plan.receipt.preimage_id)?;
            for (path, restored) in &tree {
                let actual = current.image.tree.get(path);
                anyhow::ensure!(
                    actual == preimage.image.tree.get(path) || actual == Some(restored),
                    "disk recovery conflict at {}: selected path changed after preparation",
                    path.as_str()
                );
            }
            preflight(&root.path, &tree, &key, true)?;
            plan
        } else {
            validate_fresh_selection(&root, &key, &tree, &current, request)?;
            // Persist the automatic preimage through the same native lake before touching disk.
            let before_ref = format!("agentvfs-host-preimage/{key}");
            let preimage = self.commit(&before_ref, None, &format!("preimage-{key}"), &current)?;
            let receipt = DiskRecoveryReceipt {
                semantics: "disk-overlay-v1".into(),
                operation_id: request.operation_id.clone(),
                target_version: request.target_version.clone(),
                snapshot_id: request.snapshot_id.clone(),
                preimage_version: preimage.version,
                preimage_id: preimage.snapshot_id,
                files: tree.values().filter(|v| v.is_some()).count(),
                bytes: tree.values().flatten().map(Vec::len).sum(),
                selected_paths: request.paths.clone(),
            };
            let plan = Plan {
                format: "agentvfs-disk-overlay-v1".into(),
                request: request.clone(),
                root: root.clone(),
                receipt,
                complete: false,
            };
            self.persist_recovery_plan(&name, &plan)?;
            plan
        };
        apply(&root, &tree, &key, &mut observer)?;
        plan.complete = true;
        self.persist_recovery_plan(&name, &plan)?;
        Ok(plan.receipt)
    }
}
