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
//! ## Auth
//! Optional shared secret on the caller→agentvfs hop: set `AGENTVFS_HTTP_TOKEN` and `/execute`
//! requires `Authorization: Bearer <token>`. Unset = no auth (warn at startup; production runs this
//! in the internal network). The *end caller's* token is in the request body's `caller.token`, not
//! in the HTTP header (which authenticates the orchestrator to agentvfs — a separate concern).
//!
//! ## Caveat
//! `stdout` is returned as a UTF-8-lossy string — fine for the bash-text the agents produce; binary
//! command output (a `cat` on a `.png`) gets lossy-converted. A `stdout_b64` mode is a follow-up.

use crate::build_resource;
use agentvfs::{Caller, Workspace};
use anyhow::{Context, Result};
use axum::{
    extract::State,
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
}

#[derive(Deserialize)]
struct ExecuteRequest {
    /// mountpoint → resource spec (same syntax as `agentvfs run --mount /p=<spec>`).
    #[serde(default)]
    mounts: BTreeMap<String, String>,
    cmdline: String,
    #[serde(default)]
    caller: Option<Caller>,
}

#[derive(Serialize)]
struct ExecuteResponse {
    stdout: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    redirected_to: Option<String>,
}

/// Bind `0.0.0.0:port` and serve until a shutdown signal (Ctrl-C / `SIGTERM`), draining in-flight
/// `/execute` requests first. No TLS (run behind a TLS-terminating proxy in production). Min — Node-free,
/// pure Rust.
pub async fn run(port: u16) -> Result<()> {
    let token = std::env::var("AGENTVFS_HTTP_TOKEN")
        .ok()
        .filter(|s| !s.is_empty());
    if token.is_none() {
        tracing::warn!("AGENTVFS_HTTP_TOKEN not set — accepting all /execute requests (DEV ONLY; set it in production)");
    }
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/execute", post(execute))
        .with_state(AppState { token });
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

async fn execute(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ExecuteRequest>,
) -> Result<Json<ExecuteResponse>, (StatusCode, String)> {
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

    // Build the workspace from the mount spec. Empty mounts → a bare RAM scratch at `/` (matches the CLI).
    let mut ws = Workspace::new();
    if let Some(c) = req.caller {
        ws = ws.caller(c);
    }
    if req.mounts.is_empty() {
        ws = ws.mount("/", Arc::new(agentvfs::resources::RamResource::new()));
    } else {
        for (at, spec) in &req.mounts {
            let resource = build_resource(spec).map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    format!("bad mount {at}={spec}: {e:#}"),
                )
            })?;
            ws = ws.mount(at, resource);
        }
    }

    let out = ws
        .execute(&req.cmdline)
        .await
        .map_err(|e| (StatusCode::UNPROCESSABLE_ENTITY, format!("{e:#}")))?;
    Ok(Json(ExecuteResponse {
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        redirected_to: out.redirected_to.map(|p| p.as_str().to_owned()),
    }))
}
