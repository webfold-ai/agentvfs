#![cfg(feature = "managed-history")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use agentvfs::history::native::DurableHistory;
use serde_json::Value;
use std::{
    path::Path,
    process::{Command, Output},
};

fn run(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_agentvfs"))
        .args([
            "--mount",
            &format!("/work=disk:{}", root.join("source").display()),
            "history",
            "--store",
            root.join("lake").to_str().unwrap(),
        ])
        .args(args)
        .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
        .output()
        .unwrap()
}
fn success(output: Output) -> Vec<u8> {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

#[test]
fn ordinary_cli_persists_forks_and_reopens_selected_versions() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/history-cli-fixtures")
        .join(std::process::id().to_string());
    std::fs::create_dir_all(root.join("source/empty")).unwrap();
    std::fs::write(root.join("source/.gitignore"), "ignored\n").unwrap();
    std::fs::write(root.join("source/ignored"), "synthetic cache").unwrap();
    std::fs::write(root.join("source/dirty"), "dirty-before").unwrap();
    let initial: Value = serde_json::from_slice(&success(run(
        &root,
        &[
            "seal",
            "--mount",
            "/work",
            "--ref-name",
            "fixture/main",
            "--operation-id",
            "seal-1",
        ],
    )))
    .unwrap();
    let version = initial["version"].as_str().unwrap();
    let id = initial["snapshot_id"].as_str().unwrap();
    std::fs::write(root.join("source/dirty"), "dirty-after").unwrap();
    let later: Value = serde_json::from_slice(&success(run(
        &root,
        &[
            "seal",
            "--mount",
            "/work",
            "--ref-name",
            "fixture/main",
            "--expected-ref",
            version,
            "--operation-id",
            "seal-2",
        ],
    )))
    .unwrap();
    assert_ne!(initial["version"], later["version"]);
    assert!(!run(
        &root,
        &[
            "seal",
            "--mount",
            "/work",
            "--ref-name",
            "fixture/main",
            "--expected-ref",
            version,
            "--operation-id",
            "stale"
        ]
    )
    .status
    .success());
    assert_eq!(
        success(run(
            &root,
            &[
                "run",
                "--version",
                version,
                "--snapshot-id",
                id,
                "cat /work/dirty"
            ]
        )),
        b"dirty-before"
    );
    assert_eq!(
        success(run(
            &root,
            &[
                "run",
                "--version",
                version,
                "--snapshot-id",
                id,
                "cat /work/ignored"
            ]
        )),
        b"synthetic cache"
    );
    success(run(
        &root,
        &[
            "run",
            "--version",
            version,
            "--snapshot-id",
            id,
            "--save-as",
            "fixture/fork",
            "--operation-id",
            "fork-1",
            "echo fork > /work/dirty",
        ],
    ));
    let receipt = DurableHistory::open(&root.join("lake"))
        .unwrap()
        .operation("fixture/fork", "fork-1")
        .unwrap()
        .unwrap();
    assert_eq!(
        success(run(
            &root,
            &[
                "run",
                "--version",
                &receipt.version,
                "--snapshot-id",
                &receipt.snapshot_id,
                "cat /work/dirty"
            ]
        )),
        b"fork\n"
    );
    assert_eq!(
        std::fs::read(root.join("source/dirty")).unwrap(),
        b"dirty-after"
    );
    let excluded: Value = serde_json::from_slice(&success(run(
        &root,
        &[
            "seal",
            "--mount",
            "/work",
            "--ref-name",
            "fixture/excluded",
            "--operation-id",
            "exclude-1",
            "--exclude",
            "/ignored",
        ],
    )))
    .unwrap();
    assert!(!run(
        &root,
        &[
            "run",
            "--version",
            excluded["version"].as_str().unwrap(),
            "--snapshot-id",
            excluded["snapshot_id"].as_str().unwrap(),
            "cat /work/ignored"
        ]
    )
    .status
    .success());
    #[cfg(unix)]
    {
        std::fs::write(root.join("source/unrelated"), "preserve me").unwrap();
        let current: Value = serde_json::from_slice(&success(run(
            &root,
            &[
                "seal",
                "--mount",
                "/work",
                "--ref-name",
                "fixture/current",
                "--operation-id",
                "current-1",
            ],
        )))
        .unwrap();
        let restore = [
            "recover",
            "--version",
            version,
            "--snapshot-id",
            id,
            "--expected-current-id",
            current["snapshot_id"].as_str().unwrap(),
            "--operation-id",
            "disk-1",
            "--path",
            "/dirty",
            "--path",
            "/ignored",
        ];
        let mut dry_run = restore.to_vec();
        dry_run.push("--dry-run");
        let preview: Value = serde_json::from_slice(&success(run(&root, &dry_run))).unwrap();
        assert_eq!(preview["current_id"], current["snapshot_id"]);
        assert_eq!(
            preview["files_to_write"],
            serde_json::json!(["/dirty", "/ignored"])
        );
        assert_eq!(preview["changed_files"], serde_json::json!(["/dirty"]));
        assert_eq!(
            std::fs::read(root.join("source/dirty")).unwrap(),
            b"dirty-after"
        );
        let mut stale = dry_run.clone();
        stale[6] = "stale-seal";
        assert!(!run(&root, &stale).status.success());
        let recovered: Value = serde_json::from_slice(&success(run(&root, &restore))).unwrap();
        assert_eq!(recovered["semantics"], "disk-overlay-v1");
        assert_eq!(recovered["files"], 2);
        assert_eq!(
            std::fs::read(root.join("source/dirty")).unwrap(),
            b"dirty-before"
        );
        assert_eq!(
            std::fs::read(root.join("source/ignored")).unwrap(),
            b"synthetic cache"
        );
        assert_eq!(
            std::fs::read(root.join("source/unrelated")).unwrap(),
            b"preserve me"
        );
        assert_eq!(
            success(run(
                &root,
                &[
                    "run",
                    "--version",
                    recovered["preimage_version"].as_str().unwrap(),
                    "--snapshot-id",
                    recovered["preimage_id"].as_str().unwrap(),
                    "cat /work/dirty"
                ]
            )),
            b"dirty-after"
        );
    }
    assert!(!run(
        &root,
        &[
            "seal",
            "--mount",
            "/work",
            "--ref-name",
            "fixture/metadata",
            "--operation-id",
            "host-1",
            "--require-host-metadata"
        ]
    )
    .status
    .success());
}
