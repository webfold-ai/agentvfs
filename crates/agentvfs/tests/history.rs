#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use agentvfs::{
    history::{CapturePolicy, SealedSnapshot},
    resources::RamResource,
    Caller, Resource, VPath, Workspace,
};
use std::sync::Arc;

fn ram() -> Workspace {
    Workspace::new().mount("/work", Arc::new(RamResource::new()))
}

#[tokio::test]
async fn seal_fork_rewind_preserves_parent_and_preimage() {
    let mut parent = ram();
    parent
        .write(&VPath::new("/work/dirty"), "dirty".into())
        .await
        .unwrap();
    parent
        .write(&VPath::new("/work/.ignored/cache"), "cache".into())
        .await
        .unwrap();
    let (res, _) = parent.resolve(&VPath::new("/work")).unwrap();
    res.mkdir(&VPath::new("/empty"), &Caller::default())
        .await
        .unwrap();
    let saved = parent
        .seal(&VPath::new("/work"), &CapturePolicy::default())
        .await
        .unwrap();
    assert_eq!(saved.files(), 2);
    assert_eq!(saved.bytes(), 10);
    let encoded = saved.encode().unwrap();
    let verified = SealedSnapshot::decode(saved.id(), &encoded).unwrap();
    let fork = parent.fork_snapshot(&verified).await.unwrap();
    fork.write(&VPath::new("/work/dirty"), "fork".into())
        .await
        .unwrap();
    assert_eq!(
        &parent.read(&VPath::new("/work/dirty")).await.unwrap()[..],
        b"dirty"
    );
    assert_eq!(
        fork.stat(&VPath::new("/work/empty")).await.unwrap().kind,
        agentvfs::FileKind::Dir
    );
    parent
        .write(&VPath::new("/work/new"), "later".into())
        .await
        .unwrap();
    let current = parent
        .seal(&VPath::new("/work"), &CapturePolicy::default())
        .await
        .unwrap();
    assert!(parent.rewind(&saved, saved.id()).await.is_err());
    assert!(parent.read(&VPath::new("/work/new")).await.is_ok());
    let before = parent.rewind(&saved, current.id()).await.unwrap();
    assert_eq!(before.id(), current.id());
    assert!(parent.read(&VPath::new("/work/new")).await.is_err());
    assert_eq!(
        parent
            .seal(&VPath::new("/work"), &CapturePolicy::default())
            .await
            .unwrap()
            .id(),
        saved.id()
    );
}

#[tokio::test]
async fn exclusions_nested_mounts_and_principal_are_not_authority() {
    let nested = Arc::new(RamResource::new());
    nested
        .write(&VPath::new("/secret"), "managed".into(), &Caller::default())
        .await
        .unwrap();
    let mut ws = ram().mount("/work/managed", nested);
    ws.write(&VPath::new("/work/private"), "secret".into())
        .await
        .unwrap();
    let policy = CapturePolicy {
        exclude: vec![VPath::new("/private")],
        require_host_metadata: false,
    };
    let seal = ws.seal(&VPath::new("/work"), &policy).await.unwrap();
    assert_eq!(seal.files(), 0);
    let fork = ws.fork_snapshot(&seal).await.unwrap();
    assert!(fork.read(&VPath::new("/work/private")).await.is_err());
    assert!(fork
        .read(&VPath::new("/work/managed/secret"))
        .await
        .is_err());
    assert!(ws.rewind(&seal, seal.id()).await.is_err()); // never erase local exclusions
    let full = ws
        .seal(&VPath::new("/work"), &CapturePolicy::default())
        .await
        .unwrap();
    ws.rewind(&full, full.id()).await.unwrap();
    assert_eq!(
        &ws.read(&VPath::new("/work/managed/secret")).await.unwrap()[..],
        b"managed"
    );
    let other = ram()
        .caller(Caller {
            tenant: Some("other".into()),
            ..Caller::default()
        })
        .mount("/work/managed", Arc::new(RamResource::new()));
    assert!(other.fork_snapshot(&full).await.is_err());
    assert!(ws
        .seal(
            &VPath::new("/work"),
            &CapturePolicy {
                require_host_metadata: true,
                ..CapturePolicy::default()
            }
        )
        .await
        .is_err());
    assert!(ws
        .seal(&VPath::new("/work/not-a-mount"), &CapturePolicy::default())
        .await
        .is_err());
}

#[tokio::test]
async fn identity_and_decode_reject_corruption_and_traversal() {
    let ws = ram();
    let image = ws
        .seal(&VPath::new("/work"), &CapturePolicy::default())
        .await
        .unwrap();
    assert!(SealedSnapshot::decode("wrong", &image.encode().unwrap()).is_err());
    let mut json: serde_json::Value = serde_json::from_slice(&image.encode().unwrap()).unwrap();
    json["tree"]["/../escape"] = serde_json::json!([1, 2]);
    let bytes = serde_json::to_vec(&json).unwrap();
    assert!(SealedSnapshot::decode(&blake3::hash(&bytes).to_hex().to_string(), &bytes).is_err());
}

#[cfg(feature = "disk")]
fn fixture() -> std::path::PathBuf {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/history-fixtures")
        .join(format!(
            "history-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
    std::fs::create_dir_all(&path).unwrap();
    path
}

#[cfg(feature = "disk")]
#[tokio::test]
async fn disk_dirty_ignored_and_empty_directory_logical_fidelity() {
    let root = fixture();
    std::fs::write(root.join(".gitignore"), "ignored\n").unwrap();
    std::fs::write(root.join("dirty"), "changed").unwrap();
    std::fs::write(root.join("ignored"), "synthetic cache").unwrap();
    std::fs::create_dir(root.join("empty")).unwrap();
    let ws = Workspace::new().mount(
        "/work",
        Arc::new(agentvfs::resources::DiskResource::new(&root)),
    );
    let image = ws
        .seal(&VPath::new("/work"), &CapturePolicy::default())
        .await
        .unwrap();
    assert_eq!(image.files(), 3);
    let fork = ws.fork_snapshot(&image).await.unwrap();
    fork.write(&VPath::new("/work/dirty"), "fork".into())
        .await
        .unwrap();
    assert_eq!(std::fs::read(root.join("dirty")).unwrap(), b"changed");
    assert_eq!(
        &fork.read(&VPath::new("/work/ignored")).await.unwrap()[..],
        b"synthetic cache"
    );
    assert_eq!(
        fork.stat(&VPath::new("/work/empty")).await.unwrap().kind,
        agentvfs::FileKind::Dir
    );
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("dirty", root.join("link")).unwrap();
        assert!(ws
            .seal(&VPath::new("/work"), &CapturePolicy::default())
            .await
            .is_err());
        let policy = CapturePolicy {
            exclude: vec![VPath::new("/link")],
            ..CapturePolicy::default()
        };
        assert!(ws.seal(&VPath::new("/work"), &policy).await.is_ok());
    }
}

#[cfg(all(feature = "native-history", feature = "disk"))]
#[tokio::test]
async fn native_persist_reopen_in_fresh_process() {
    use agentvfs::history::native::DurableHistory;
    let root = fixture();
    let source = root.join("source");
    std::fs::create_dir(&source).unwrap();
    std::fs::write(source.join("dirty"), "dirty bytes").unwrap();
    std::fs::write(source.join(".ignored"), "synthetic cache").unwrap();
    let ws = Workspace::new().mount(
        "/work",
        Arc::new(agentvfs::resources::DiskResource::new(&source)),
    );
    let snapshot = ws
        .seal(&VPath::new("/work"), &CapturePolicy::default())
        .await
        .unwrap();
    let dir = root.join("lake");
    let receipt = {
        let mut history = DurableHistory::open(&dir).unwrap();
        let receipt = history
            .commit("fixture/main", None, "op-1", &snapshot)
            .unwrap();
        assert_eq!(
            history
                .commit("fixture/main", None, "op-1", &snapshot)
                .unwrap(),
            receipt
        );
        assert!(history
            .commit("fixture/main", None, "op-2", &snapshot)
            .is_err());
        receipt
    };
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "native_child_reopen", "--nocapture"])
        .env("AGENTVFS_HISTORY_CHILD", &dir)
        .env("AGENTVFS_HISTORY_VERSION", &receipt.version)
        .env("AGENTVFS_HISTORY_ID", &receipt.snapshot_id)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "child: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    assert_eq!(std::fs::read(source.join("dirty")).unwrap(), b"dirty bytes");
    let history = DurableHistory::open(&dir).unwrap();
    assert_eq!(
        history.operation("fixture/main", "op-1").unwrap().unwrap(),
        receipt
    );
}

#[cfg(all(feature = "native-history", feature = "disk"))]
#[tokio::test]
async fn native_child_reopen() {
    let Ok(dir) = std::env::var("AGENTVFS_HISTORY_CHILD") else {
        return;
    };
    let version = std::env::var("AGENTVFS_HISTORY_VERSION").unwrap();
    let id = std::env::var("AGENTVFS_HISTORY_ID").unwrap();
    let history =
        agentvfs::history::native::DurableHistory::open(std::path::Path::new(&dir)).unwrap();
    let image = history.load(&version, &id).unwrap();
    let mut ws = ram();
    let current = ws
        .seal(&VPath::new("/work"), &CapturePolicy::default())
        .await
        .unwrap();
    ws.rewind(&image, current.id()).await.unwrap();
    let fork = ws.fork_snapshot(&image).await.unwrap();
    fork.write(&VPath::new("/work/dirty"), "fork".into())
        .await
        .unwrap();
    assert_eq!(
        &ws.read(&VPath::new("/work/dirty")).await.unwrap()[..],
        b"dirty bytes"
    );
    assert_eq!(
        &fork.read(&VPath::new("/work/dirty")).await.unwrap()[..],
        b"fork"
    );
    assert_eq!(
        &ws.read(&VPath::new("/work/.ignored")).await.unwrap()[..],
        b"synthetic cache"
    );
    assert_eq!(
        history.head("fixture/main").as_deref(),
        Some(version.as_str())
    );
}
