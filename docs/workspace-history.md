# Logical workspace history: first native slice

This implements a logical VFS restore point, **not Furrow parity or a host filesystem image**.
Operately: `agentvfs-snapshot-fork-FhhFShwX1vWOmU4u5kaUee`; Orca item 139.

## Callable interface

Library manifest: `crates/agentvfs/Cargo.toml`, package `agentvfs`.

```rust,ignore
use agentvfs::{Workspace, VPath};
use agentvfs::history::{CapturePolicy, SealedSnapshot};
use agentvfs::history::native::{DurableHistory, PersistedSnapshot}; // native-history feature

let saved = workspace.seal(&VPath::new("/work"), &CapturePolicy::default()).await?;
let mut history = DurableHistory::open(lake_directory)?;
let receipt = history.commit("authorized-repo/main", expected_ref, operation_id, &saved)?;
// commit returns only after native iotaDB seal_to_dir succeeds without skipped/divergent refs.
drop(history);
let history = DurableHistory::open(lake_directory)?;
let saved = history.load(&receipt.version, &receipt.snapshot_id)?;
let fork: Workspace = workspace.fork_snapshot(&saved).await?;
let preimage: SealedSnapshot = workspace.rewind(&saved, expected_current_snapshot_id).await?;
let outcome: Option<PersistedSnapshot> = history.operation("authorized-repo/main", operation_id)?;
```

`PersistedSnapshot` has public `operation_id`, `ref_name`, `parent`, `snapshot_id`, `version`.
`SealedSnapshot` exposes `id`, `mount`, `files`, `bytes`, `encode`, verified `decode`.
Its representation is private; an ID binds format, caller subject/tenant (never bearer token),
mountpoint, explicit exclusions, nested mount boundaries, file bytes and empty directories.
Unknown formats, noncanonical paths, missing parents, exclusions in an archive and ID mismatches refuse.

`DurableHistory` owns an exclusive advisory lock for the lifetime of a session, then loads the
existing native Lorelake. Cooperating local processes must use that lock/ownership boundary;
this is **not distributed CAS** against arbitrary iotaDB writers. A commit checks expected ref,
stages a native codeface commit, stores the operation outcome under a content-derived operation
ref, calls native `seal_to_dir`, then returns. Matching retries return the prior receipt;
reusing an operation ID with different input refuses. Recovery queries a receipt without
repeating filesystem work and verifies the associated snapshot is readable. After a persistence
error, close and reopen before retrying: the on-disk native seal can have partially progressed.

Telos owns tenant/repository/task/agent claims, fencing and serialized intent/result. This API
never creates a grant from those strings. The host supplies an already authorized `Workspace`
and exact eligible mountpoint. Telos's `SnapshotBackend` adapter must bind the complete request,
including its authorized mount identity, into its durable operation key. A snapshot is not an
access token: a destination must have the matching subject/tenant, mount eligibility and boundary.

## Ordinary CLI

Build the supported native profile (default builds remain lightweight):

```sh
cargo build -p agentvfs-cli --no-default-features --features managed-history --locked
agentvfs --mount /work=disk:/owned/synthetic-source history --store /owned/synthetic-lake seal \
  --mount /work --ref-name fixture/main --operation-id seal-1
# stdout: JSON receipt; subsequent seals require --expected-ref VERSION.
agentvfs --mount /work=disk:/owned/synthetic-source history --store /owned/synthetic-lake run \
  --version VERSION --snapshot-id SNAPSHOT_ID 'cat /work/dirty'
agentvfs --mount /work=disk:/owned/synthetic-source history --store /owned/synthetic-lake run \
  --version VERSION --snapshot-id SNAPSHOT_ID --save-as fixture/fork --operation-id fork-1 \
  'echo changed > /work/dirty'
```

Each command is a new process. `run` remounts the verified image as isolated RAM using the
configured mount/caller authority, then invokes the ordinary VFS command interface. With
`save-as`, the resulting fork is sealed to native history; without it, edits expire at process
exit. Output remains command stdout; a saved fork's receipt is logged to stderr and is also
queryable by operation ID. This is not a host shell or Git worktree launcher.
The history store must be outside every configured disk capture root.

## Fidelity and restoration boundary

* Captures ordinary local files, dirty bytes, ignored/untracked state and empty directories.
  Git ignores are deliberately not exclusion rules; use `--exclude /relative/subtree` explicitly.
* Never reads a nested mount through its parent, including a mount hidden below an otherwise
  absent parent directory. Forks do not copy uncaptured mounts or their grants.
* RAM capture is one mutex-protected tree read. Disk capture requires quiescent authorized writers;
  it is not an adversarial race-proof filesystem snapshot. Symlinks (including root ancestors),
  hard links, special files and non-UTF8 names refuse rather than invent fidelity.
* The `require_host_metadata` request always refuses. Modes, xattrs, ownership, timestamps,
  hard-link identity, staged/unstaged Git-index semantics and live-database consistency are NOT
  represented by this format. A synthetic ignored cache is bytes, not a quiescent-database claim.
* `rewind` requires exclusive `&mut Workspace`, verifies the expected current image, builds a
  complete replacement, then swaps ONE selected VFS mount to RAM. The returned image is the
  automatic pre-rewind seal. Existing nested mounts remain mounted. Explicit local exclusions
  currently refuse rewind instead of deleting excluded state.
* This logical rewind **never rewrites host files**, deletes unrelated host paths or changes the
  legacy persistent mount/tar restore behavior. It does not offer durable host rewind. To survive
  restart, persist the selected image and remount it through the API/CLI above. Clients requiring
  host path or metadata fidelity must refuse this logical mode, not silently substitute it.

## Durable selected-path disk recovery (separate API/receipt)

The Unix `native-history` + `disk` profile additionally exposes:

```rust,ignore
use agentvfs::history::native::recovery::{DiskRecoveryRequest, DiskRecoveryReceipt};
let request = DiskRecoveryRequest {
    operation_id, target_version, snapshot_id, expected_current_id,
    paths: vec![VPath::new("/dirty"), VPath::new("/ignored")],
};
let preview = history.preview_disk_recovery(&workspace, &request).await?;
let receipt: DiskRecoveryReceipt = history.recover_disk(&workspace, &request).await?;
let status = history.disk_recovery_status(&workspace, &VPath::new("/work"), &request.operation_id).await?;
```

Add `--dry-run` to `history recover` to inspect a fresh request. The JSON shows
the checked current seal, every file the overlay would write (including files
whose bytes already match), files whose bytes would change, and directories it
would create. Preview writes no preimage, operation record or workspace file.
Applying the same request rechecks the expected seal. Prepared or completed
operations use the recovery status API.

This receipt says **`semantics: disk-overlay-v1`**, not logical mount rewind. It includes the
native target version/ID, automatic durable preimage version/ID, selected paths, file count and
byte count. The host supplies an authorized DiskResource; RAM/remote mounts refuse. Caller and
nested mount boundaries must match the saved image. A canonical host root + device/inode binds
the prepared journal to the mounted directory; the native lake must be disjoint from that root.
Telos must continue holding its task/tenant edit fence across recovery.

On first prepare, the expected current seal must match and every selected path must exist in the
snapshot and pass type/parent preflight. The automatic preimage is persisted through native
iotaDB, then a native codeface recovery plan is sealed BEFORE any host change. Selected regular
files are written to operation-owned, create-new temporary siblings (mode 0600), fsynced,
renamed over the selected target and followed by parent-directory fsync. Empty selected
directories are created. All selected bytes are verified before native completion is sealed.

A process killed before completion leaves a prepared plan. Reopening the native lake and
resupplying the exact request checks each selected path against its preimage and its intended
result. A third value reports the conflicting path before the retry writes any files. Different
inputs under that operation ID refuse. `disk_recovery_status` distinguishes prepared/completed
without replaying writes. Completed replay returns its historical receipt and does not overwrite
subsequent independent edits. Failures can leave a partial overlay, never a false all-tree
atomicity claim; pending state and the preimage remain available for resolution.

**Scope:** selected logical regular-file bytes/empty directories, with quiescent writers on a
case-sensitive local Unix filesystem (tested on Linux). There are NO deletions: excluded,
managed-mount and unrelated files remain untouched. File/directory type changes, symlinks and
hardlinks refuse. Host modes/xattrs/ownership/timestamps, staged Git-index semantics and live
DB consistency are not preserved; new/replaced files are mode 0600. This is not full-tree host
rewind, nor defense against hostile concurrent path renames. Keep these fidelity limits visible.

CLI (same `managed-history` profile):

```sh
agentvfs --mount /work=disk:/owned/synthetic-source history --store /owned/synthetic-lake recover \
  --version VERSION --snapshot-id SNAPSHOT_ID --expected-current-id CURRENT_ID \
  --operation-id recovery-1 --path /dirty --path /ignored
```

`tests/disk_recovery.rs` measures a real SIGKILL (signal 9) after the first fsync+rename, then
resumes from another OS process. It restores 2 files/31 bytes (including ignored synthetic bytes)
and an empty directory, preserves excluded/unrelated/managed physical files, verifies the durable
preimage, pending/completed queries, stale-ID refusal and changed-input/completed-replay controls.
Two top-level tests passed, including the child entry point; the parent drives both killed and
resumed OS processes. The earlier logical-fork test evidence is unchanged, not a new result.

## Native reuse and measured integration finding

Actual dependency: `webfold-ai/iotadb` default branch pin
`4a96b3a03a55f9c8117b87e99c109ba7beaccd43`, Apache-2.0, used as a dependency without copied source.
The existing AgentVFS `iotadb` mounts are local Store/ChunkStore abstractions with in-memory test
backends; neither is a production Lorelake persistence adapter. This feature calls the real
`codeface::commit_paths`, native refs/chunks, `seal_to_dir` and `load_from_dir`. There is no second
object store. Logical payloads currently use JSON inside native codeface blobs; no per-file native
merge/index semantics are claimed.

The fresh-process test initially exposed a real pin limitation: `codeface::read_blob` calls
resident-only `get_chunk_bytes`, while `load_from_dir` intentionally leaves bytes disk-backed.
The adapter resolves its two direct codeface entries with `tree_at` then uses native
`read_chunk_into`, which reads and verifies disk-backed chunks without hydrating the whole lake.
It does not copy or replace codeface's object storage.

Behavior inventory: Agent-Field/furrow at
`dac1280f81773d1f000a66fc841d9df406134da7`, 21 rows in the comparison sheet. No Furrow code was copied.
Existing repository attribution and notices remain in place.

## Regression gates

```sh
cargo-slot test -p agentvfs --features native-history --locked -j 2
cargo-slot test -p agentvfs-cli --no-default-features --features managed-history --locked -j 2
cargo-slot test -p agentvfs-cli --no-default-features --features managed-history --test history_cli --locked -j 2
cargo-slot clippy -p agentvfs-cli -p agentvfs --all-targets --no-default-features --features agentvfs-cli/managed-history --locked -j 2 -- -D warnings
```

The supported-profile clippy gate passes. Full all-feature compilation is separately blocked by
15 pre-existing remote-backend errors plus two warnings (missing reqwest/transport::client and
artifacts trait/Caps mismatches), reproduced from an untouched archive of default head `10ef8e0`.
PR CI additionally cannot authenticate to the private native dependency `webfold-ai/iotadb`;
providing organization-approved dependency-read access is an owner/CI administration boundary,
not a reason to embed credentials or replace native storage with an in-memory mock.

The library fresh-process test persists changed and ignored synthetic files, exits the owning
lake session, reopens from a separate OS process, loads/forks/rewinds selected bytes, changes the
fork and checks the host parent remains intact. The CLI test performs independent process seals,
stale-ref refusal, selected-version read, fork modification/persistence/reopen, ignored-byte read,
explicit exclusion and metadata-fidelity refusal. Other tests check preimage and expected-ID
rewind, empty directories, nested mount retention, principal mismatch, corruption/path validation,
and symlink refusal. Fixtures live under this worktree's ignored `target/`, never real workspaces.

## Staged remainder (item 139 remains open)

1. Full-tree owned-host materialization/rewind beyond the delivered selected-path disk overlay,
   capture-plan grants bound to scope/head, quiescence proof and host metadata fidelity/refusal.
2. Watch and turn-end sealing, attribution, independent shared timelines and resumable events.
3. Native per-file codeface trees; checked three-way merge/conflicts/preview. Telos owns claims
   and command verification authority; do not use last-write-wins whole-lake merges.
4. Try/keep/revert and test-driven bisection over dirty images using the existing execution owner,
   not another shell implementation (items 29/136 remain out of scope).
5. Retention, shrink/reclaim and exact logical/physical accounting without losing recoverability.
6. Full cold-archive verification/retirement receipts, inspection/UI/MCP and cross-client wiring.
7. Encrypted incremental remote publication, divergent-head retention, scoped path/range reads
   and integrity proofs. No remote credentials, relay service or production capture is used here.

This first slice is callable and durable for logical images, not proof of those remaining flows.
