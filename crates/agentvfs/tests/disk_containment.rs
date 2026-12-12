//! `DiskResource` containment: a symlink inside the root must never read, list, stat or write
//! anything outside it (item 489, step 4; design G4).
//!
//! Every escape row plants a symlink inside the root that points at a directory the test owns
//! OUTSIDE the root, holding a sentinel file with no secret content, then drives the resource the
//! way an agent does (the restricted shell's `cat`/`ls`, or the `Workspace` API) and asserts the
//! sentinel never comes back and the outside tree is never changed.
//!
//! The containment model follows telos `path_jail` (`telos-agent/src/tools/path_jail.rs`,
//! `resolve_within`): resolve component by component, never lexically. agentvfs chooses the
//! "refuse" side of that model: any symlink component is refused, and the walk is fd-anchored
//! (`openat` + `O_NOFOLLOW`), so a symlink swapped in after a check cannot be followed either.
#![cfg(all(feature = "disk", unix))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use agentvfs::{resources::DiskResource, Caller, Resource, VPath, Workspace};
use std::{
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

const SENTINEL: &str = "SENTINEL-OUTSIDE-THE-ROOT-489";
const INSIDE: &str = "inside-bytes";

struct Fixture {
    root: PathBuf,
    outside: PathBuf,
}

/// `<target>/disk-containment-fixtures/<pid>/<label>/{root,outside}`; never /tmp.
fn fixture(label: &str) -> Fixture {
    let base = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/disk-containment-fixtures")
        .join(std::process::id().to_string())
        .join(label);
    let _ = std::fs::remove_dir_all(&base);
    let root = base.join("root");
    let outside = base.join("outside");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("outside.txt"), SENTINEL).unwrap();
    std::fs::write(root.join("inside.txt"), INSIDE).unwrap();
    Fixture { root, outside }
}

fn ws(root: &Path) -> Workspace {
    Workspace::new().mount("/work", Arc::new(DiskResource::new(root)))
}

fn disk(root: &Path) -> DiskResource {
    DiskResource::new(root)
}

fn leaked(out: &anyhow::Result<agentvfs::shell::ExecOutput>) -> bool {
    match out {
        Ok(o) => String::from_utf8_lossy(&o.stdout).contains(SENTINEL),
        Err(e) => format!("{e:#}").contains(SENTINEL),
    }
}

/// The outside tree is exactly what the fixture made: one file, unchanged.
fn outside_untouched(f: &Fixture) {
    let names: Vec<String> = std::fs::read_dir(&f.outside)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        names,
        vec!["outside.txt".to_owned()],
        "outside tree changed"
    );
    assert_eq!(
        std::fs::read_to_string(f.outside.join("outside.txt")).unwrap(),
        SENTINEL,
        "outside file overwritten"
    );
}

// ── read escapes (the PoC: `cat` through a planted symlink) ────────────────

#[tokio::test]
async fn escape_symlink_to_outside_file_cat() {
    let f = fixture("file");
    symlink(f.outside.join("outside.txt"), f.root.join("leak")).unwrap();
    let w = ws(&f.root);
    let out = w.execute("cat /work/leak").await;
    assert!(!leaked(&out), "cat read a file outside the root: {out:?}");
    assert!(out.is_err(), "a symlink component must be refused");
    assert!(w.read(&VPath::new("/work/leak")).await.is_err());
    assert!(w
        .read_page(&VPath::new("/work/leak"), 0, 4096)
        .await
        .is_err());
    // the control: an ordinary file inside the root still reads
    let ok = w.execute("cat /work/inside.txt").await.unwrap();
    assert_eq!(&ok.stdout[..], INSIDE.as_bytes());
}

#[tokio::test]
async fn escape_symlink_to_outside_dir_ls_and_cat() {
    let f = fixture("dir");
    symlink(&f.outside, f.root.join("dirlink")).unwrap();
    let w = ws(&f.root);
    let ls = w.execute("ls /work/dirlink").await;
    assert!(
        !matches!(&ls, Ok(o) if String::from_utf8_lossy(&o.stdout).contains("outside.txt")),
        "ls listed a directory outside the root: {ls:?}"
    );
    assert!(w.list(&VPath::new("/work/dirlink")).await.is_err());
    let cat = w.execute("cat /work/dirlink/outside.txt").await;
    assert!(!leaked(&cat), "cat through a dir symlink leaked: {cat:?}");
    assert!(cat.is_err());
    assert!(w
        .stat(&VPath::new("/work/dirlink/outside.txt"))
        .await
        .is_err());
}

/// A relative target that climbs out with a `..` chain. The VFS path itself has no `..` (VPath
/// normalises lexically), so the escape lives entirely in the link target.
#[tokio::test]
async fn escape_dotdot_chain_relative_target() {
    let f = fixture("dotdot");
    std::fs::create_dir_all(f.root.join("a/b")).unwrap();
    symlink("../../../outside/outside.txt", f.root.join("a/b/up")).unwrap();
    assert_eq!(
        std::fs::read_to_string(f.root.join("a/b/up")).unwrap(),
        SENTINEL,
        "fixture: the link must really reach outside on the host"
    );
    let w = ws(&f.root);
    let out = w.execute("cat /work/a/b/up").await;
    assert!(!leaked(&out), "`..` chain in a link target leaked: {out:?}");
    assert!(out.is_err());
    // A `..` in the VFS path is normalised before it reaches the resource: regression row.
    let lexical = w.execute("cat /work/a/../../outside/outside.txt").await;
    assert!(
        !leaked(&lexical),
        "lexical `..` escaped the mount: {lexical:?}"
    );
}

#[tokio::test]
async fn escape_absolute_target() {
    let f = fixture("absolute");
    let abs = std::fs::canonicalize(f.outside.join("outside.txt")).unwrap();
    assert!(abs.is_absolute());
    symlink(&abs, f.root.join("abs")).unwrap();
    let w = ws(&f.root);
    let out = w.execute("cat /work/abs").await;
    assert!(!leaked(&out), "absolute link target leaked: {out:?}");
    assert!(out.is_err());
}

/// A symlink loop must be refused promptly (no hang, no stack overflow).
#[tokio::test]
async fn escape_symlink_loop_refused() {
    let f = fixture("loop");
    symlink("b", f.root.join("a")).unwrap();
    symlink("a", f.root.join("b")).unwrap();
    symlink("self", f.root.join("self")).unwrap();
    let w = ws(&f.root);
    for p in ["/work/a", "/work/b", "/work/self", "/work/a/x"] {
        let r = tokio::time::timeout(std::time::Duration::from_secs(10), w.read(&VPath::new(p)))
            .await
            .expect("loop resolution must not hang");
        assert!(r.is_err(), "{p} should be refused");
    }
}

/// The resource is built (the only "root check" base has) and only THEN is the symlink planted.
#[tokio::test]
async fn escape_symlink_planted_after_resource_built() {
    let f = fixture("late");
    let w = ws(&f.root);
    assert_eq!(
        &w.read(&VPath::new("/work/inside.txt")).await.unwrap()[..],
        INSIDE.as_bytes()
    );
    symlink(&f.outside, f.root.join("late")).unwrap();
    let out = w.execute("cat /work/late/outside.txt").await;
    assert!(
        !leaked(&out),
        "a symlink planted after construction leaked: {out:?}"
    );
    assert!(out.is_err());
}

/// TOCTOU: a directory component is swapped between a real in-root directory and a symlink to the
/// outside dir while reads run. A check-then-open implementation loses this race; an fd-anchored
/// `O_NOFOLLOW` walk cannot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn escape_symlink_swapped_during_reads() {
    let f = fixture("swap");
    let real = f.root.join("real");
    std::fs::create_dir_all(&real).unwrap();
    std::fs::write(real.join("outside.txt"), INSIDE).unwrap();
    std::fs::rename(&real, f.root.join("sub")).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let swapper = {
        let (root, outside, stop) = (f.root.clone(), f.outside.clone(), stop.clone());
        std::thread::spawn(move || {
            let (sub, parked) = (root.join("sub"), root.join("parked"));
            while !stop.load(Ordering::Relaxed) {
                std::fs::rename(&sub, &parked).unwrap();
                symlink(&outside, &sub).unwrap();
                std::thread::yield_now();
                std::fs::remove_file(&sub).unwrap();
                std::fs::rename(&parked, &sub).unwrap();
                std::thread::yield_now();
            }
        })
    };
    let w = ws(&f.root);
    let p = VPath::new("/work/sub/outside.txt");
    let (mut leaks, mut inside) = (0u32, 0u32);
    for _ in 0..20_000 {
        if let Ok(b) = w.read(&p).await {
            if &b[..] == SENTINEL.as_bytes() {
                leaks += 1;
            } else {
                inside += 1;
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    swapper.join().unwrap();
    assert_eq!(
        leaks, 0,
        "swapped symlink leaked {leaks} times ({inside} inside reads)"
    );
    assert!(inside > 0, "the race never exercised the in-root state");
}

// ── write escapes ──────────────────────────────────────────────────────────

#[tokio::test]
async fn escape_write_through_symlinked_file_and_dir() {
    let f = fixture("write");
    symlink(f.outside.join("outside.txt"), f.root.join("leak")).unwrap();
    symlink(&f.outside, f.root.join("dirlink")).unwrap();
    let w = ws(&f.root);
    // shell redirect onto a symlinked file
    let _ = w.execute("echo overwritten > /work/leak").await;
    // API write onto the link, and under the dir link (incl. a new nested dir)
    assert!(w
        .write(&VPath::new("/work/leak"), "overwritten".into())
        .await
        .is_err());
    assert!(w
        .write(&VPath::new("/work/dirlink/new.txt"), "planted".into())
        .await
        .is_err());
    assert!(w
        .write(&VPath::new("/work/dirlink/deep/new.txt"), "planted".into())
        .await
        .is_err());
    // shell cp: out of the dir link, and into it
    let cp_out = w.execute("cp /work/dirlink/outside.txt /work/stolen").await;
    assert!(cp_out.is_err());
    assert!(
        !f.root.join("stolen").exists(),
        "cp copied an outside file in"
    );
    assert!(w
        .execute("cp /work/inside.txt /work/dirlink/copied")
        .await
        .is_err());
    // the resource's own mkdir / rename / remove (no shell verb reaches them yet)
    let r = disk(&f.root);
    let c = Caller::default();
    assert!(r.mkdir(&VPath::new("/dirlink/made"), &c).await.is_err());
    std::fs::write(f.root.join("mv-me"), "x").unwrap();
    assert!(r
        .rename(&VPath::new("/mv-me"), &VPath::new("/dirlink/moved"), &c)
        .await
        .is_err());
    assert!(r
        .rename(
            &VPath::new("/dirlink/outside.txt"),
            &VPath::new("/stolen"),
            &c
        )
        .await
        .is_err());
    assert!(!f.root.join("stolen").exists());
    assert!(r
        .remove(&VPath::new("/dirlink/outside.txt"), false, &c)
        .await
        .is_err());
    assert!(r
        .remove(&VPath::new("/leak"), false, &c)
        .await
        .is_ok_and(|()| !f.root.join("leak").exists()));
    outside_untouched(&f);
}

/// Removing a symlink (even recursively) unlinks the link itself and never touches its target.
#[tokio::test]
async fn removing_a_symlink_only_unlinks_the_link() {
    let f = fixture("rmlink");
    symlink(&f.outside, f.root.join("dirlink")).unwrap();
    let r = disk(&f.root);
    r.remove(&VPath::new("/dirlink"), true, &Caller::default())
        .await
        .unwrap();
    assert!(std::fs::symlink_metadata(f.root.join("dirlink")).is_err());
    outside_untouched(&f);
}

// ── in-root behaviour is unchanged (controls) ──────────────────────────────

#[tokio::test]
async fn in_root_operations_still_work() {
    let f = fixture("control");
    let w = ws(&f.root);
    w.write(&VPath::new("/work/x/y/z.txt"), "zz".into())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(f.root.join("x/y/z.txt")).unwrap(),
        "zz"
    );
    assert_eq!(
        &w.execute("cat /work/x/y/z.txt").await.unwrap().stdout[..],
        b"zz"
    );
    let ls = w.execute("ls /work/x/y").await.unwrap();
    assert!(String::from_utf8_lossy(&ls.stdout).contains("z.txt"));
    assert_eq!(
        w.stat(&VPath::new("/work/x")).await.unwrap().kind,
        agentvfs::FileKind::Dir
    );
    assert_eq!(
        w.stat(&VPath::new("/work/x/y/z.txt")).await.unwrap().size,
        Some(2)
    );
    assert_eq!(
        &w.read_page(&VPath::new("/work/x/y/z.txt"), 1, 10)
            .await
            .unwrap()[..],
        b"z"
    );
    w.write(&VPath::new("/work/x/y/z.txt"), "shorter".into())
        .await
        .unwrap();
    w.write(&VPath::new("/work/x/y/z.txt"), "s".into())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(f.root.join("x/y/z.txt")).unwrap(),
        "s"
    );
    w.execute("cp /work/x/y/z.txt /work/x/copy.txt")
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(f.root.join("x/copy.txt")).unwrap(),
        "s"
    );
    let r = disk(&f.root);
    let c = Caller::default();
    r.mkdir(&VPath::new("/m/n"), &c).await.unwrap();
    r.mkdir(&VPath::new("/m/n"), &c).await.unwrap(); // idempotent, like create_dir_all
    assert!(f.root.join("m/n").is_dir());
    r.rename(&VPath::new("/x/y/z.txt"), &VPath::new("/m/n/moved.txt"), &c)
        .await
        .unwrap();
    assert!(f.root.join("m/n/moved.txt").is_file());
    r.rename(
        &VPath::new("/m/n/moved.txt"),
        &VPath::new("/new/dir/moved.txt"),
        &c,
    )
    .await
    .unwrap();
    assert!(f.root.join("new/dir/moved.txt").is_file());
    assert!(
        r.remove(&VPath::new("/m"), false, &c).await.is_err(),
        "non-empty dir"
    );
    r.remove(&VPath::new("/m"), true, &c).await.unwrap();
    assert!(!f.root.join("m").exists());
    r.remove(&VPath::new("/x/copy.txt"), false, &c)
        .await
        .unwrap();
    assert!(!f.root.join("x/copy.txt").exists());
    assert!(
        r.remove(&VPath::new("/"), true, &c).await.is_err(),
        "the root stays"
    );
    assert!(f.root.is_dir());
    let names: Vec<String> = r
        .list(&VPath::new("/"), &c)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert!(names.contains(&"inside.txt".to_owned()) && names.contains(&"new".to_owned()));
    assert_eq!(
        w.stat(&VPath::new("/work")).await.unwrap().kind,
        agentvfs::FileKind::Dir
    );
}
