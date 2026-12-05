//! `agentvfs` CLI — run bash-subset commands against a unified VFS, (FUSE) mount it, snapshot/restore.
//!
//! Subcommands: `run '<cmdline>'` (one-shot), `info` (mount table), `serve [--port 8770]` (expose
//! `execute` over HTTP — the `agent-worker` `vfs_execute` sidecar), `snapshot <tar>` / `restore <tar>`
//! (the snapshotable mounts ↔ a tar archive), `mount` (FUSE — TODO). Mounts come from `--config <toml>`
//! (a `[mounts]` table of `"/path" = "<spec>"` — see `workspace.example.toml`) and/or repeatable
//! `--mount /path=spec` flags (`ram`, `disk:/host/root`, `s3:bucket[/prefix]`, `github:owner/repo[@ref]`,
//! `lakehouse:<spice-url>`, `ferrousgate:<gate-url>`, `mem:<mem-server-url>` — per the build's features;
//! `--mount` overrides a config entry on a clashing path; neither given ⇒ a bare RAM scratch at `/`).
//! The FUSE mount is still TODO.
//!
//! Logs → stderr (stdout stays clean for command output); level via `RUST_LOG` (default
//! `info,agentvfs=debug`). If `OTEL_EXPORTER_OTLP_ENDPOINT` is set, spans also export there
//! (OTLP/HTTP, batched); `OTEL_SERVICE_NAME` overrides the resource name (default `agentvfs`).
//! `agentvfs serve` drains in-flight requests on Ctrl-C / `SIGTERM`.

use agentvfs::{resources::RamResource, Workspace};
use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use opentelemetry_otlp::WithExportConfig as _;
use std::{collections::BTreeMap, sync::Arc};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::Layer as _;

mod http;

#[derive(Parser)]
#[command(
    name = "agentvfs",
    version,
    about = "A unified virtual filesystem for AI agents"
)]
struct Cli {
    /// Load the mount table from a TOML config (`[mounts]` of `"/path" = "<spec>"` — see
    /// `workspace.example.toml`). `--mount` flags are layered on top (overriding on a clashing path).
    #[arg(long, value_name = "FILE")]
    config: Option<String>,
    /// Mount a resource: `--mount /path=ram` or `--mount /repo=disk:/abs/host/dir`. Repeatable.
    #[arg(long = "mount", value_name = "PATH=SPEC")]
    mounts: Vec<String>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run a bash-subset command line against the workspace (e.g. `cat /repo/README.md | wc -l`).
    Run { cmdline: String },
    /// Print the mount table.
    Info,
    /// Serve `execute` over HTTP at `POST /execute` (`{mounts, cmdline, caller}` → `{stdout, redirected_to}`).
    /// Fixed-mount mode accepts only host-configured mounts and requires orchestrator authentication.
    Serve {
        /// Listen on this TCP port.
        #[arg(long, default_value_t = 8770)]
        port: u16,
        /// Use only startup mounts in this single-workspace service. Reject request mount overrides.
        #[arg(long)]
        fixed_mounts: bool,
        /// Publish call output as read-only files in this workspace-owned directory.
        #[arg(long, requires = "fixed_mounts")]
        results_dir: Option<std::path::PathBuf>,
        /// Grant this VFS command (repeatable). With grants, redirects are denied.
        #[arg(long = "allow-command", requires = "fixed_mounts")]
        commands: Vec<String>,
    },
    /// (TODO) Expose the workspace as a real FUSE filesystem at PATH (needs the `fuse` feature).
    Mount { path: String },
    /// Snapshot the workspace's snapshotable mounts (RAM/Disk — the remote ones are skipped) to a tar at PATH.
    Snapshot { path: String },
    /// Restore a tar (from `snapshot`) into the workspace — each file goes to whatever mount owns its path.
    Restore { path: String },
    /// Native iotaDB logical restore points (requires the managed-history build profile).
    #[cfg(feature = "managed-history")]
    History {
        /// Host-authorized native lake directory; keep it outside the captured mount.
        #[arg(long)]
        store: std::path::PathBuf,
        #[command(subcommand)]
        action: HistoryAction,
    },
}

#[cfg(feature = "managed-history")]
#[derive(Subcommand)]
enum HistoryAction {
    /// Durably recover selected paths into the authorized disk mount, preserving other files.
    /// Unix logical-byte overlay only, not full-tree or metadata rewind; resumes exact requests.
    #[cfg(unix)]
    Recover {
        #[arg(long)]
        version: String,
        #[arg(long)]
        snapshot_id: String,
        #[arg(long)]
        expected_current_id: String,
        #[arg(long)]
        operation_id: String,
        #[arg(long = "path", required = true)]
        paths: Vec<String>,
        /// List files to write and directories to create without applying the overlay.
        #[arg(long)]
        dry_run: bool,
    },
    /// Seal a configured local scratch mount and persist a checked, idempotent version.
    Seal {
        #[arg(long)]
        mount: String,
        #[arg(long)]
        ref_name: String,
        #[arg(long)]
        expected_ref: Option<String>,
        #[arg(long)]
        operation_id: String,
        #[arg(long)]
        exclude: Vec<String>,
        #[arg(long)]
        require_host_metadata: bool,
    },
    /// Reopen a saved version as isolated RAM, run a VFS command, optionally persist a fork.
    /// No host files are rewritten; without save-as, edits expire with this process.
    Run {
        #[arg(long)]
        version: String,
        #[arg(long)]
        snapshot_id: String,
        #[arg(long)]
        save_as: Option<String>,
        #[arg(long)]
        operation_id: Option<String>,
        cmdline: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let otel = init_telemetry();
    let result = run(Cli::parse()).await;
    if let Some(provider) = otel {
        let _ = provider.shutdown();
    }
    result
}

async fn run(cli: Cli) -> Result<()> {
    let mut mounts = BTreeMap::new();
    // 1. config file (if any) — `[mounts]` of `"/path" = "<spec>"`.
    #[cfg(feature = "config")]
    if let Some(path) = cli.config.as_deref() {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading workspace config {path}"))?;
        let cfg = agentvfs::config::WorkspaceConfig::from_toml(&text)?;
        mounts.extend(cfg.mounts);
    }
    #[cfg(not(feature = "config"))]
    if cli.config.is_some() {
        anyhow::bail!("--config needs the `config` feature — rebuild with `--features config` (it's in the default set)");
    }
    // 2. --mount flags on top (override a config mount on the same path).
    for m in &cli.mounts {
        let (at, spec) = m.split_once('=').context("bad --mount (want PATH=SPEC)")?;
        mounts.insert(at.to_string(), spec.to_string());
    }

    match cli.cmd {
        Cmd::Run { cmdline } => {
            let out = build_workspace(&mounts)?.execute(&cmdline).await?;
            if let Some(p) = out.redirected_to {
                tracing::info!(path = %p.as_str(), bytes = out.stdout.len(), "wrote");
            } else {
                use std::io::Write;
                std::io::stdout().write_all(&out.stdout).context("writing stdout")?;
            }
        }
        Cmd::Info => {
            use std::io::Write;
            let mut o = std::io::stdout();
            let ws = build_workspace(&mounts)?;
            for mp in ws.mountpoints() {
                let (r, _) = ws.resolve(&mp)?;
                writeln!(o, "{}\t{}", mp.as_str(), r.id()).context("write")?;
            }
        }
        Cmd::Serve { port, fixed_mounts, results_dir, commands } => http::run(port, fixed_mounts.then_some(mounts), results_dir, commands).await?,
        Cmd::Mount { path } => anyhow::bail!("`agentvfs mount {path}` not implemented yet — rebuild with `--features fuse` once the FUSE bridge (the `fuser` crate) is wired"),
        Cmd::Snapshot { path } => {
            let ws = build_workspace(&mounts)?;
            let f = std::io::BufWriter::new(std::fs::File::create(&path).with_context(|| format!("creating {path}"))?);
            let stats = ws.snapshot(f).await.with_context(|| format!("snapshotting to {path}"))?;
            tracing::info!(path = %path, files = stats.files, bytes = stats.bytes, mounts_skipped = stats.mounts_skipped, "snapshot written");
        }
        #[cfg(feature = "managed-history")]
        Cmd::History { store, action } => {
            use agentvfs::history::{native::DurableHistory, CapturePolicy};
            use agentvfs::VPath;
            use std::io::Write;
            let ws = build_workspace(&mounts)?;
            // Opening a lake can create files: refuse capture/store overlap before opening.
            let store_path = std::path::absolute(&store)?;
            for spec in mounts.values() {
                if let Some(root) = spec.strip_prefix("disk:") {
                    let root = std::fs::canonicalize(root)?;
                    let mut ancestor = store_path.as_path();
                    while !ancestor.exists() { ancestor = ancestor.parent().context("invalid history store")?; }
                    let existing = std::fs::canonicalize(ancestor)?;
                    anyhow::ensure!(!existing.starts_with(&root), "history store must be outside disk capture roots");
                }
            }
            let mut history = DurableHistory::open(&store)?;
            match action {
                #[cfg(unix)]
                HistoryAction::Recover {
                    version,
                    snapshot_id,
                    expected_current_id,
                    operation_id,
                    paths,
                    dry_run,
                } => {
                    use agentvfs::history::native::recovery::DiskRecoveryRequest;
                    let request = DiskRecoveryRequest {
                        operation_id,
                        target_version: version,
                        snapshot_id,
                        expected_current_id,
                        paths: paths.iter().map(|p| VPath::new(p)).collect(),
                    };
                    let result = if dry_run {
                        serde_json::to_string(&history.preview_disk_recovery(&ws, &request).await?)?
                    } else {
                        serde_json::to_string(&history.recover_disk(&ws, &request).await?)?
                    };
                    writeln!(std::io::stdout(), "{result}")?;
                }
                HistoryAction::Seal { mount, ref_name, expected_ref, operation_id, exclude, require_host_metadata } => {
                    let policy = CapturePolicy { exclude: exclude.iter().map(|p| VPath::new(p)).collect(), require_host_metadata };
                    let snapshot = ws.seal(&VPath::new(&mount), &policy).await?;
                    let receipt = history.commit(&ref_name, expected_ref.as_deref(), &operation_id, &snapshot)?;
                    writeln!(std::io::stdout(), "{}", serde_json::to_string(&receipt)?)?;
                }
                HistoryAction::Run { version, snapshot_id, save_as, operation_id, cmdline } => {
                    anyhow::ensure!(save_as.is_some() == operation_id.is_some(), "save-as and operation-id must be supplied together");
                    let snapshot = history.load(&version, &snapshot_id)?;
                    let fork = ws.fork_snapshot(&snapshot).await?;
                    let out = fork.execute(&cmdline).await?;
                    std::io::stdout().write_all(&out.stdout)?;
                    if let (Some(name), Some(operation_id)) = (save_as, operation_id) {
                        let saved = fork.seal(snapshot.mount(), &CapturePolicy::default()).await?;
                        let receipt = history.commit(&name, None, &operation_id, &saved)?;
                        tracing::info!(receipt = %serde_json::to_string(&receipt)?, "fork persisted; stdout contains command output only");
                    }
                }
            }
        }
        Cmd::Restore { path } => {
            let ws = build_workspace(&mounts)?;
            let f = std::io::BufReader::new(std::fs::File::open(&path).with_context(|| format!("opening {path}"))?);
            let stats = ws.restore(f).await.with_context(|| format!("restoring from {path}"))?;
            tracing::info!(path = %path, files = stats.files, bytes = stats.bytes, "restored");
        }
    }
    Ok(())
}

/// Init the global `tracing` subscriber: env-filter (`RUST_LOG`, default `info,agentvfs=debug`) + a
/// stderr fmt layer (stdout stays clean for `run`/`info` command output) + — if
/// `OTEL_EXPORTER_OTLP_ENDPOINT` is set — an OTLP/HTTP batch span exporter. Returns the tracer
/// provider, if any, so `main` can `shutdown()` it (flush) on the way out.
fn init_telemetry() -> Option<opentelemetry_sdk::trace::SdkTracerProvider> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "info,agentvfs=debug".into());
    let fmt = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .boxed();
    let provider: Option<opentelemetry_sdk::trace::SdkTracerProvider> =
        std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .ok()
            .filter(|e| !e.trim().is_empty())
            .and_then(|endpoint| {
                let service = std::env::var("OTEL_SERVICE_NAME")
                    .ok()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "agentvfs".to_owned());
                let exporter = opentelemetry_otlp::SpanExporter::builder()
                    .with_http()
                    .with_endpoint(format!("{}/v1/traces", endpoint.trim_end_matches('/')))
                    .build()
                    .ok()?; // exporter-build failure ⇒ run without trace export
                let resource = opentelemetry_sdk::Resource::builder()
                    .with_service_name(service)
                    .build();
                // The exporter uses the async reqwest client, so batches must be exported from inside
                // the Tokio runtime: the SDK's default (thread-based) batch processor has no reactor.
                let batch =
                    opentelemetry_sdk::trace::span_processor_with_async_runtime::BatchSpanProcessor::builder(
                        exporter,
                        opentelemetry_sdk::runtime::Tokio,
                    )
                    .build();
                let p = opentelemetry_sdk::trace::SdkTracerProvider::builder()
                    .with_span_processor(batch)
                    .with_resource(resource)
                    .build();
                opentelemetry::global::set_tracer_provider(p.clone());
                Some(p)
            });
    let otel_layer = provider.as_ref().map(|p| {
        use opentelemetry::trace::TracerProvider as _;
        tracing_opentelemetry::layer().with_tracer(p.tracer("agentvfs"))
    });
    tracing_subscriber::registry()
        .with(filter)
        .with(fmt)
        .with(otel_layer)
        .init();
    provider
}

/// Resolves on Ctrl-C (`SIGINT`) or, on unix, `SIGTERM` — what a container runtime sends to stop.
/// Used by `agentvfs serve` to drain in-flight `/execute` requests before the process exits.
pub(crate) async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = term => {}
    }
    tracing::info!("agentvfs: shutdown signal received — draining in-flight requests");
}

fn build_workspace(mounts: &BTreeMap<String, String>) -> Result<Workspace> {
    let mut ws = Workspace::new();
    if mounts.is_empty() {
        return Ok(ws.mount("/", Arc::new(RamResource::new())));
    }
    for (at, spec) in mounts {
        let resource = build_resource(spec)?;
        ws = ws.mount(at, resource);
    }
    Ok(ws)
}

fn build_resource(spec: &str) -> Result<Arc<dyn agentvfs::Resource>> {
    match spec.split_once(':') {
        None if spec == "ram" => Ok(Arc::new(RamResource::new())),
        #[cfg(feature = "local_sessions")]
        None if spec == "claude" => Ok(Arc::new(agentvfs::resources::ClaudeResource::new()?)),
        #[cfg(feature = "local_sessions")]
        None if spec == "codex" => Ok(Arc::new(agentvfs::resources::CodexResource::new()?)),
        #[cfg(feature = "local_sessions")]
        Some(("claude", root)) if !root.is_empty() => Ok(Arc::new(
            agentvfs::resources::ClaudeResource::from_root(root),
        )),
        #[cfg(feature = "local_sessions")]
        Some(("codex", root)) if !root.is_empty() => Ok(Arc::new(
            agentvfs::resources::CodexResource::from_root(root),
        )),
        #[cfg(feature = "disk")]
        Some(("disk", root)) => Ok(Arc::new(agentvfs::resources::DiskResource::new(root))),
        #[cfg(feature = "s3")]
        Some(("s3", config)) => {
            Ok(Arc::new(parse_s3(config).with_context(|| {
                format!("building s3 resource from `{spec}`")
            })?))
        }
        #[cfg(feature = "github")]
        Some(("github", config)) => {
            Ok(Arc::new(parse_github(config).with_context(|| {
                format!("building github resource from `{spec}`")
            })?))
        }
        #[cfg(feature = "lakehouse")]
        Some(("lakehouse", config)) => Ok(Arc::new(
            agentvfs::resources::LakehouseResource::new(config)
                .with_context(|| format!("building lakehouse resource from `{spec}`"))?,
        )),
        #[cfg(feature = "ferrousgate")]
        Some(("ferrousgate", config)) => Ok(Arc::new(
            agentvfs::resources::FerrousgateResource::new(config)
                .with_context(|| format!("building ferrousgate resource from `{spec}`"))?,
        )),
        #[cfg(feature = "mem")]
        Some(("mem", config)) => Ok(Arc::new(agentvfs::resources::MemResource::new(config))),
        #[cfg(feature = "artifacts")]
        Some(("artifacts", config)) => {
            // artifacts:<base_url>:<bearer_token> — e.g.
            // --mount /artifacts=artifacts:http://127.0.0.1:8181:$CONDUIT_SERVICE_TOKEN
            // Or set $PTYKTOS_ARTIFACT_URL / $CONDUIT_SERVICE_TOKEN; <config> can be empty
            // to fall back to those env vars.
            let (base, token) = if let Some((b, t)) = config.split_once(':') {
                (b.to_string(), t.to_string())
            } else {
                (
                    std::env::var("PTYKTOS_ARTIFACT_URL")
                        .unwrap_or_else(|_| "http://127.0.0.1:8181".into()),
                    std::env::var("CONDUIT_SERVICE_TOKEN").unwrap_or_default(),
                )
            };
            Ok(Arc::new(agentvfs::resources::ArtifactsResource::new(
                base, token,
            )))
        }
        _ => anyhow::bail!(
            "unknown mount spec — supported in this build: `ram`{}; see the README.",
            {
                let mut hint = String::new();
                if cfg!(feature = "disk") {
                    hint.push_str(", `disk:/host/root`");
                }
                if cfg!(feature = "s3") {
                    hint.push_str(", `s3:<bucket>[/<prefix>]` or `s3:http(s)://<endpoint>/<bucket>[/<prefix>]`");
                }
                if cfg!(feature = "github") {
                    hint.push_str(", `github:<owner>/<repo>[@<ref>]`");
                }
                if cfg!(feature = "lakehouse") {
                    hint.push_str(
                        ", `lakehouse:<spice-url>` (e.g. `lakehouse:http://spiced:8090`)",
                    );
                }
                if cfg!(feature = "ferrousgate") {
                    hint.push_str(
                        ", `ferrousgate:<gate-url>` (e.g. `ferrousgate:http://ferrousgate:4999`)",
                    );
                }
                if cfg!(feature = "mem") {
                    hint.push_str(", `mem:<mem-server-url>` (e.g. `mem:http://mem-server:7785`)");
                }
                if cfg!(feature = "local_sessions") {
                    hint.push_str(
                        ", `claude[:/session/root]`, `codex[:/session/root]`, `pi[:/session/root]`",
                    );
                }
                hint
            }
        ),
    }
}

/// Parse the `s3:` spec. Two forms:
/// - `<bucket>[/<prefix>]` — endpoint/region/creds from env (`AWS_*`)
/// - `http(s)://<host>[:port]/<bucket>[/<prefix>]` — explicit endpoint, creds from env
#[cfg(feature = "s3")]
fn parse_s3(spec: &str) -> Result<agentvfs::resources::S3Resource> {
    use agentvfs::resources::S3Resource;
    if let Some(rest) = spec
        .strip_prefix("http://")
        .or_else(|| spec.strip_prefix("https://"))
    {
        let proto = if spec.starts_with("https://") {
            "https://"
        } else {
            "http://"
        };
        let (host_port, after_host) = rest.split_once('/').unwrap_or((rest, ""));
        let endpoint = format!("{proto}{host_port}");
        let (bucket, prefix) = after_host.split_once('/').unwrap_or((after_host, ""));
        if bucket.is_empty() {
            anyhow::bail!("s3 spec: missing bucket — expected `s3:http(s)://endpoint/bucket[/prefix]`, got `{spec}`");
        }
        S3Resource::with_endpoint(endpoint, bucket, prefix)
    } else {
        let (bucket, prefix) = spec.split_once('/').unwrap_or((spec, ""));
        if bucket.is_empty() {
            anyhow::bail!("s3 spec: missing bucket — expected `s3:<bucket>[/<prefix>]` or `s3:http(s)://endpoint/bucket[/prefix]`, got `{spec}`");
        }
        S3Resource::new(bucket, prefix)
    }
}

/// Parse the `github:` spec. Form: `<owner>/<repo>[@<ref>]` — e.g. `github:rust-lang/rust` or
/// `github:rust-lang/rust@main`. Token from `$GITHUB_TOKEN`; empty ref ⇒ the repo's default branch.
#[cfg(feature = "github")]
fn parse_github(spec: &str) -> Result<agentvfs::resources::GitHubResource> {
    use agentvfs::resources::GitHubResource;
    let (name, git_ref) = spec.split_once('@').unwrap_or((spec, ""));
    let (owner, repo) = name.split_once('/').ok_or_else(|| {
        anyhow::anyhow!("github spec: expected `github:<owner>/<repo>[@<ref>]`, got `{spec}`")
    })?;
    if owner.is_empty() || repo.is_empty() {
        anyhow::bail!("github spec: empty owner or repo in `{spec}`");
    }
    GitHubResource::new(owner, repo, git_ref)
}
