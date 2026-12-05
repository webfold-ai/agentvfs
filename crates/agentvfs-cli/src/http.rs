//! `agentvfs serve` — expose a workspace's `execute` over HTTP. Lets `agent-worker`'s `vfs_execute`
//! activity (and Claude Code / Codex / scripts) run bash against an `agentvfs` workspace as a
//! sidecar — no embedding the `agentvfs` crate into every caller.
//!
//! ## Routes
//! - `GET /healthz` → `"ok"`
//! - `POST /execute` with `{ "mounts": { "/work": "ram", "/repo": "disk:/abs/path", "/s3": "s3:bucket/prefix", … },
//!     "cmdline": "cat /repo/x | grep y | wc -l", "caller": { "subject": …, "token": …, "tenant": … } }`
//!   → `{ "stdout": "<utf-8-lossy>", "redirected_to": "/work/out.txt" | null }`. The `mounts` are
//!   resolved with the same spec parser the `agentvfs run --mount` CLI uses (`ram`, `disk:/host/root`,
//!   `s3:bucket[/prefix]`, `github:owner/repo[@ref]`, `lakehouse:<spice-url>`, `ferrousgate:<gate-url>`,
//!   `mem:<mem-server-url>` — per the build's features). `caller` is optional; its `token` is forwarded
//!   to ferrousgate-backed resources (confused-deputy: the workspace acts as the caller, not as the service).
//!
//! With `serve --fixed-mounts`, only the startup table is available and the orchestrator bearer is required.
//! Use one service per authorized workspace. RAM mounts are fresh for each request.
//!
//! ## Auth
//! Optional shared secret on the caller→agentvfs hop: set `AGENTVFS_HTTP_TOKEN` and `/execute`
//! requires `Authorization: Bearer <token>`. Unset = no auth (warn at startup; production runs this
//! in the internal network). The *end caller's* token is in the request body's `caller.token`, not
//! in the HTTP header (which authenticates the orchestrator to agentvfs — a separate concern).
//!
//! ## Caveat
//! `stdout` is returned as a UTF-8-lossy string — fine for the bash-text the agents produce; binary
//! command output (a `cat` on a `.png`) gets lossy-converted. A `stdout_b64` mode is a follow-up.

use crate::build_workspace;
use agentvfs::{
    resources::call_results::{CallResults, SavedResult, MOUNT},
    Caller, Resource, VPath,
};
use anyhow::{Context, Result};
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::Json,
    routing::{get, post},
    Router,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone)]
struct AppState {
    token: Option<String>,
    results: Option<Arc<CallResults>>,
    commands: Option<Arc<[String]>>,
    fixed_mounts: Option<Arc<BTreeMap<String, String>>>,
}

#[derive(Deserialize)]
struct ExecuteRequest {
    /// mountpoint → resource spec (same syntax as `agentvfs run --mount /p=<spec>`).
    #[serde(default)]
    mounts: BTreeMap<String, String>,
    cmdline: String,
    #[serde(default)]
    result_mode: ResultMode,
    #[serde(default)]
    caller: Option<Caller>,
}

#[derive(Default, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum ResultMode {
    #[default]
    Inline,
    File,
}

#[derive(Serialize)]
struct ExecuteResponse {
    stdout: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<SavedResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    redirected_to: Option<String>,
}

/// Bind `0.0.0.0:port` and serve until a shutdown signal (Ctrl-C / `SIGTERM`), draining in-flight
/// `/execute` requests first. No TLS (run behind a TLS-terminating proxy in production). Min — Node-free,
/// pure Rust.
pub async fn run(
    port: u16,
    fixed_mounts: Option<BTreeMap<String, String>>,
    results_dir: Option<std::path::PathBuf>,
    commands: Vec<String>,
) -> Result<()> {
    let token = std::env::var("AGENTVFS_HTTP_TOKEN")
        .ok()
        .filter(|s| !s.is_empty());
    anyhow::ensure!(
        fixed_mounts.is_none() || token.is_some(),
        "fixed mounts require authenticated orchestration"
    );
    if token.is_none() {
        tracing::warn!("AGENTVFS_HTTP_TOKEN not set — accepting all /execute requests (DEV ONLY; set it in production)");
    }
    let results = if let Some(root) = results_dir {
        let mounts = fixed_mounts
            .as_ref()
            .context("result files require fixed mounts")?;
        let root = root.canonicalize()?;
        for (at, spec) in mounts {
            let at = VPath::new(at);
            anyhow::ensure!(
                at.as_str() != MOUNT && !at.as_str().starts_with(&format!("{MOUNT}/")),
                "reserved result mount"
            );
            if let Some(disk) = spec.strip_prefix("disk:") {
                let disk = std::fs::canonicalize(disk)?;
                anyhow::ensure!(
                    !root.starts_with(&disk) && !disk.starts_with(&root),
                    "disk and result directories overlap"
                );
            }
        }
        Some(Arc::new(CallResults::open(&root)?))
    } else {
        None
    };
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/execute", post(execute))
        .route("/results/:name", get(result_page))
        .with_state(AppState {
            token,
            results,
            commands: (!commands.is_empty()).then(|| commands.into()),
            fixed_mounts: fixed_mounts.map(Arc::new),
        });
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port))
        .await
        .with_context(|| format!("binding 0.0.0.0:{port}"))?;
    tracing::info!(
        port,
        "agentvfs serve listening (Ctrl-C / SIGTERM to drain + stop)"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(crate::shutdown_signal())
        .await
        .context("serving")
}

fn authorize(state: &AppState, headers: &HeaderMap) -> Result<(), (StatusCode, String)> {
    // Optional bearer on the orchestrator→agentvfs hop.
    if let Some(expected) = state.token.as_deref() {
        let got = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .unwrap_or("");
        if got != expected {
            return Err((
                StatusCode::UNAUTHORIZED,
                "missing/incorrect bearer token".into(),
            ));
        }
    }

    Ok(())
}

#[derive(Deserialize)]
struct Page {
    offset: u64,
    limit: usize,
}

async fn result_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Query(page): Query<Page>,
) -> Result<bytes::Bytes, (StatusCode, String)> {
    authorize(&state, &headers)?;
    let store = state
        .results
        .as_ref()
        .ok_or_else(|| (StatusCode::NOT_FOUND, "result directory unavailable".into()))?;
    if !(1..=65536).contains(&page.limit) || name.contains('/') {
        return Err((StatusCode::BAD_REQUEST, "invalid result page".into()));
    }
    store
        .read_page(
            &VPath::new(&name),
            &Caller::default(),
            page.offset,
            page.limit,
        )
        .await
        .map_err(|_| (StatusCode::NOT_FOUND, "result unavailable".into()))
}

async fn execute(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ExecuteRequest>,
) -> Result<Json<ExecuteResponse>, (StatusCode, String)> {
    authorize(&state, &headers)?;
    let mounts = match &state.fixed_mounts {
        Some(_) if !req.mounts.is_empty() => {
            return Err((StatusCode::FORBIDDEN, "mounts are fixed by the host".into()));
        }
        Some(fixed) => fixed.as_ref(),
        None => &req.mounts,
    };
    let mut ws = build_workspace(mounts).map_err(|_| {
        let status = if state.fixed_mounts.is_some() {
            StatusCode::INTERNAL_SERVER_ERROR
        } else {
            StatusCode::BAD_REQUEST
        };
        (status, "workspace mount unavailable".to_owned())
    })?;
    if req.result_mode == ResultMode::File && (state.results.is_none() || req.caller.is_some()) {
        return Err((
            StatusCode::FORBIDDEN,
            "file output requires a single workspace identity with a result directory".into(),
        ));
    }
    if let Some(results) = &state.results {
        ws = ws.mount(MOUNT, results.clone());
    }
    if let Some(caller) = req.caller {
        ws = ws.caller(caller);
    }
    let out =
        agentvfs::shell::run_pipeline_with_grants(&ws, &req.cmdline, state.commands.as_deref())
            .await
            .map_err(|e| {
                let status = if e.is::<agentvfs::shell::ShellDenied>() {
                    StatusCode::FORBIDDEN
                } else {
                    StatusCode::UNPROCESSABLE_ENTITY
                };
                (status, format!("{e:#}"))
            })?;
    let result = if req.result_mode == ResultMode::File {
        let store = state
            .results
            .as_ref()
            .ok_or_else(|| (StatusCode::FORBIDDEN, "result directory unavailable".into()))?;
        Some(store.save(&out.stdout).await.map_err(|_| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "command completed but result could not be saved".into(),
            )
        })?)
    } else {
        None
    };
    let stdout = if result.is_some() {
        &out.stdout[..out.stdout.len().min(256)]
    } else {
        &out.stdout
    };
    Ok(Json(ExecuteResponse {
        stdout: String::from_utf8_lossy(stdout).into_owned(),
        result,
        redirected_to: out.redirected_to.map(|p| p.as_str().to_owned()),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fixed_workspace_authenticates_before_rejecting_mount_overrides() -> anyhow::Result<()>
    {
        let state = AppState {
            token: Some("fixture".into()),
            results: None,
            commands: None,
            fixed_mounts: Some(Arc::new(BTreeMap::new())),
        };
        let request = || {
            Json(ExecuteRequest {
                mounts: BTreeMap::from([("/extra".into(), "ram".into())]),
                cmdline: "echo ok".into(),
                result_mode: ResultMode::Inline,
                caller: None,
            })
        };
        let mut headers = HeaderMap::new();
        let result = execute(State(state.clone()), headers.clone(), request()).await;
        assert!(matches!(result, Err((StatusCode::UNAUTHORIZED, _))));
        headers.insert(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_static("Bearer fixture"),
        );
        let result = execute(State(state.clone()), headers.clone(), request()).await;
        assert!(matches!(result, Err((StatusCode::FORBIDDEN, _))));
        let mut accepted = request();
        accepted.0.mounts.clear();
        let result = execute(State(state), headers, accepted)
            .await
            .map_err(|(status, _)| anyhow::anyhow!("expected success, got {status}"))?;
        assert_eq!(result.0.stdout.trim_end(), "ok");
        Ok(())
    }
}
