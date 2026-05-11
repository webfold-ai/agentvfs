//! `agentvfs` CLI — run bash-subset commands against a unified VFS, (FUSE) mount it, snapshot/restore.
//!
//! Subcommands: `run '<cmdline>'` (one-shot), `info` (mount table), `serve [--port 8770]` (expose
//! `execute` over HTTP — the `agent-worker` `vfs_execute` sidecar), `mount`/`snapshot`/`restore`
//! (TODO). Mounts via repeatable `--mount /path=spec` flags (`ram`, `disk:/host/root`,
//! `s3:bucket[/prefix]`, `github:owner/repo[@ref]`, `lakehouse:url`, `ferrousgate:url` — per the
//! build's features); the workspace-config TOML, FUSE mount, and snapshot/restore are TODO.

use agentvfs::{resources::RamResource, Workspace};
use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use std::sync::Arc;

mod http;

#[derive(Parser)]
#[command(name = "agentvfs", version, about = "A unified virtual filesystem for AI agents")]
struct Cli {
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
    /// The `agent-worker` `vfs_execute` sidecar. The top-level `--mount` flags are ignored — mounts come
    /// from each request body. Optional bearer auth via `AGENTVFS_HTTP_TOKEN`.
    Serve {
        /// Listen on this TCP port.
        #[arg(long, default_value_t = 8770)]
        port: u16,
    },
    /// (TODO) Expose the workspace as a real FUSE filesystem at PATH (needs the `fuse` feature).
    Mount { path: String },
    /// (TODO) Snapshot the workspace tree to a tar at PATH.
    Snapshot { path: String },
    /// (TODO) Restore a workspace tree from a tar at PATH.
    Restore { path: String },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr) // keep stdout clean for command output
        .init();
    let cli = Cli::parse();

    let mut ws = Workspace::new();
    if cli.mounts.is_empty() {
        ws = ws.mount("/", Arc::new(RamResource::new())); // a bare RAM scratch by default
    }
    for m in &cli.mounts {
        let (at, spec) = m.split_once('=').with_context(|| format!("bad --mount (want PATH=SPEC): {m}"))?;
        ws = ws.mount(at, build_resource(spec)?);
    }

    match cli.cmd {
        Cmd::Run { cmdline } => {
            let out = ws.execute(&cmdline).await?;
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
            for mp in ws.mountpoints() {
                let (r, _) = ws.resolve(&mp)?;
                writeln!(o, "{}\t{}", mp.as_str(), r.id()).context("write")?;
            }
        }
        Cmd::Serve { port } => http::run(port).await?,
        Cmd::Mount { path } => anyhow::bail!("`agentvfs mount {path}` not implemented yet — rebuild with `--features fuse` once the FUSE bridge (the `fuser` crate) is wired"),
        Cmd::Snapshot { path } => anyhow::bail!("`agentvfs snapshot {path}` not implemented yet — see Workspace::snapshot (TODO: the `tar` dep)"),
        Cmd::Restore { path } => anyhow::bail!("`agentvfs restore {path}` not implemented yet — see Workspace::restore"),
    }
    Ok(())
}

fn build_resource(spec: &str) -> Result<Arc<dyn agentvfs::Resource>> {
    match spec.split_once(':') {
        None if spec == "ram" => Ok(Arc::new(RamResource::new())),
        #[cfg(feature = "disk")]
        Some(("disk", root)) => Ok(Arc::new(agentvfs::resources::DiskResource::new(root))),
        #[cfg(feature = "s3")]
        Some(("s3", config)) => Ok(Arc::new(parse_s3(config).with_context(|| format!("building s3 resource from `{spec}`"))?)),
        #[cfg(feature = "github")]
        Some(("github", config)) => Ok(Arc::new(parse_github(config).with_context(|| format!("building github resource from `{spec}`"))?)),
        #[cfg(feature = "lakehouse")]
        Some(("lakehouse", config)) => Ok(Arc::new(agentvfs::resources::LakehouseResource::new(config).with_context(|| format!("building lakehouse resource from `{spec}`"))?)),
        #[cfg(feature = "ferrousgate")]
        Some(("ferrousgate", config)) => Ok(Arc::new(agentvfs::resources::FerrousgateResource::new(config).with_context(|| format!("building ferrousgate resource from `{spec}`"))?)),
        // mem: — TODO, behind the `mem` cargo feature
        _ => anyhow::bail!(
            "unknown mount spec `{spec}` — supported in this build: `ram`{}. The remaining remote \
             resources (mem) are TODO and feature-gated; see the README.",
            {
                let mut hint = String::new();
                if cfg!(feature = "disk") { hint.push_str(", `disk:/host/root`"); }
                if cfg!(feature = "s3") { hint.push_str(", `s3:<bucket>[/<prefix>]` or `s3:http(s)://<endpoint>/<bucket>[/<prefix>]`"); }
                if cfg!(feature = "github") { hint.push_str(", `github:<owner>/<repo>[@<ref>]`"); }
                if cfg!(feature = "lakehouse") { hint.push_str(", `lakehouse:<spice-url>` (e.g. `lakehouse:http://spiced:8090`)"); }
                if cfg!(feature = "ferrousgate") { hint.push_str(", `ferrousgate:<gate-url>` (e.g. `ferrousgate:http://ferrousgate:4999`)"); }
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
    if let Some(rest) = spec.strip_prefix("http://").or_else(|| spec.strip_prefix("https://")) {
        let proto = if spec.starts_with("https://") { "https://" } else { "http://" };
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
    let (owner, repo) = name
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("github spec: expected `github:<owner>/<repo>[@<ref>]`, got `{spec}`"))?;
    if owner.is_empty() || repo.is_empty() {
        anyhow::bail!("github spec: empty owner or repo in `{spec}`");
    }
    GitHubResource::new(owner, repo, git_ref)
}
