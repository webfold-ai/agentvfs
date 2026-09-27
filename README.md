# agentvfs

![agentvfs social preview](assets/social-card.png)

**A unified virtual filesystem for AI agents** — mount many backends side-by-side under one tree; agents touch all of them with plain bash (`cat` / `grep` / `cp` / `ls` / `wc` / `head` / pipes / redirects / globs). The agent sees *one* filesystem; a dispatcher routes each op to whichever resource owns the path, with a read-cache in front of the slow remote ones. Commands are pluggable, and you can override a command for a specific resource + filetype (e.g. `cat` on a `.parquet` in an `s3` resource → render rows as JSON instead of raw bytes). Workspaces are portable — `snapshot` / `restore` / `clone`.

> **Credit / prior art:** this is a Rust take on the idea behind **[strukto-ai/mirage](https://github.com/strukto-ai/mirage)** (Apache-2.0) — a clean-room reimplementation of *"a unified VFS for agents"*, adapted to this platform's backends (RustFS, the Iceberg lakehouse via Spice, GitHub, `mem`, the `ferrousgate` MCP tool catalog, per-run scratch). Why bother: agents reason about *one* abstraction instead of N SDKs and M MCP servers, leaning on the bash vocabulary LLMs are most fluent in — "any model that already knows bash can use it with zero new vocabulary."

## Crates

| Crate | What | Status |
| --- | --- | --- |
| `agentvfs` | the library: `Workspace` (mount table + longest-prefix path resolution + `execute(cmdline)`), the `Resource` trait (a backend that presents as a subtree), the `Command`/registry layer (bash-subset builtins + user commands + per-`(resource, ext)` overrides), a tiny pipeline interpreter (`cmd \| cmd > /path` + globs + basic quoting), the dispatcher, snapshot/restore. Resources: **RAM + Disk + S3 + GitHub + Lakehouse + Ferrousgate are real**; only `Mem` remains a feature-gated stub with the right `id()`/`caps()`/method shapes. `fuse` + `mcp` features stubbed. | skeleton — VFS + RAM + Disk + **S3** + **GitHub** + **Lakehouse** + **Ferrousgate (MCP tools)** + the shell + the override registry are real (with tests); only `Mem`, snapshot/restore, FUSE, MCP remain TODO |
| `agentvfs-cli` | `agentvfs run '<cmdline>' [--mount /p=ram --mount /repo=disk:/host/dir]`, `info`, **`serve [--port 8770]`** (HTTP: `POST /execute` `{mounts, cmdline, caller}` → `{stdout, redirected_to}` — the `agent-worker` `vfs_execute` sidecar; optional bearer via `AGENTVFS_HTTP_TOKEN`), `mount` (FUSE — stub), `snapshot`/`restore` (stub) | `run` + `info` + `serve` work; FUSE/snapshot/restore are TODO |

## Quick start

```bash
# scratch-only workspace, run a one-liner:
agentvfs run 'echo hello | cat > /note.txt'   # then: agentvfs run 'cat /note.txt'

# mount a real local dir as /repo and a RAM scratch as /work:
agentvfs --mount /repo=disk:/home/ctown/projects/twn-group --mount /work=ram \
  run 'cat /repo/agentvfs/README.md | wc -l'
agentvfs --mount /repo=disk:/home/ctown/projects/twn-group run 'ls /repo/agentvfs/crates'

# (programmatic) — embed it:
#   let ws = Workspace::new().caller(caller)
#       .mount("/work",  Arc::new(RamResource::new()))
#       .mount("/repo",  Arc::new(DiskResource::new("/abs/path")))
#       .mount("/s3",  Arc::new(S3Resource::new("my-bucket", "raw")?))    // creds/endpoint from env
#       /*            */ // .mount("/lake", Arc::new(LakehouseResource::new(spice_url)))
#   ;
#   ws.execute("grep alert /s3/logs/*.json | wc -l").await?;
#   ws.register_command("summarize", CmdScope::Global, Arc::new(MySummarize));
#   ws.register_command("cat", CmdScope::ResourceExt{ resource: "s3".into(), ext: "parquet".into() }, Arc::new(ParquetAsJson));

cargo test -p agentvfs
cargo clippy --workspace --all-targets
```

## The resource catalog

| Resource | Feature | What it mounts | Status |
| --- | --- | --- | --- |
| `RamResource` | (always) | an in-memory tree — the per-agent-run **scratch** space, and the test fixture | **real** |
| `DiskResource` | `disk` (default) | a real local directory, sandboxed to its root | **real** |
| `S3Resource` | `s3` | S3-compatible storage — **RustFS** / R2 / Wasabi / **SeaweedFS** / AWS (`lakehouse-deploy`'s object store). Mount: `s3:<bucket>[/<prefix>]` (endpoint/creds from env — `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_ALLOW_HTTP`) or `s3:http(s)://<host>/<bucket>[/<prefix>]` (endpoint explicit). | **real** (built on `object_store`'s `AmazonS3`; `mkdir` is a no-op — S3 has no real dirs; multi-object/"directory" rename is TODO — single-object rename works) |
| `GitHubResource` | `github` | a GitHub repo's tree as files — read-only. Mount: `github:<owner>/<repo>[@<ref>]` (omit `@<ref>` for the default branch); auth via `$GITHUB_TOKEN` (5000 req/hr vs 60). `cat /gh/README.md`, `ls /gh/src`, etc. | **real** (built on the GitHub REST `/repos/{owner}/{repo}/contents/{path}` endpoint; auto-handles file vs directory; bytes via `download_url` so binary + >1 MB files work) |
| `LakehouseResource` | `lakehouse` | the **Iceberg lakehouse** via **Spice** — `/<namespace>/<table>` tree (`/` lists namespaces from `information_schema.schemata`, `/<ns>` lists tables in it, `cat /<ns>/<table>` runs `SELECT * FROM "<ns>"."<table>"` and emits NDJSON — one JSON row per line, so `… \| jq .title` just works). Read-only; the `.parquet`/`.json` extension is cosmetic. Mount: `lakehouse:<spice-url>` (e.g. `lakehouse:http://spiced:8090`). The `Caller`'s `token` is forwarded as per-request `Authorization: Bearer` for the ferrousgate-fronted deployment (confused-deputy stop). | **real** (large-result streaming is TODO; writes belong on the `IcebergSink` path, not here) |
| `MemResource` | `mem` | the **`mem`** memory layer as files — `/mem/<scope>/facts`, `/mem/<scope>/episodes/<id>.json` | stub — TODO: hit `mem-server`; Caller-scoped via ferrousgate |
| `ClaudeResource`, `CodexResource` | `local_sessions` (also pulled in by `mem`) | local session JSONL from `~/.claude/projects/**/*.jsonl` and `~/.codex/sessions/**/rollout-*.jsonl` | **real** (read-only, no upload or network request; no dependency on `bedrock` — build/test with `--features local_sessions` alone if the `mem` feature's `bedrock` dep is unbuildable, see Status below) |
| `FerrousgateResource` | `ferrousgate` | the **MCP tool catalog** as files — `ls /tools` lists the available tools (`tools/list`); for each `<tool>`, `args.json` + `result.json` — **write JSON to `/<tool>/args.json` → ferrousgate invokes `tools/call` → read the result via `/<tool>/result.json`**. The `Caller`'s token forwards as the per-request `Authorization: Bearer` — ferrousgate's per-caller authz is the gate (confused-deputy stop). Mount: `ferrousgate:<gate-url>` (e.g. `ferrousgate:http://ferrousgate:4999`). | **real** (hand-rolled MCP JSON-RPC over reqwest — same wire shape as `agent-worker::FerrousgateClient::call_tool`; stateful by necessity per the write-then-read idiom — internal `Mutex<HashMap<tool, result>>` keyed on tool name; concurrent invocations of the same tool from one workspace serialise via the map — for distinct runs, use distinct workspace mounts) |

The long tail (GDrive/GDocs/Sheets/Slack/Discord/Telegram/Email/Notion/Linear/Trello/Mongo/Redis/SSH — Mirage's full catalog) is further TODO, each its own optional feature. **Auth invariant:** any resource that touches tenant data goes through `ferrousgate` carrying the `Caller` — same confused-deputy concern as `context-primer`; the bare `Ram`/`Disk` resources are per-run scratch and ignore it.

## How it fits the platform

### Local agent sessions

With the `local_sessions` feature enabled (bundled into `mem`, but standalone and dependency-free
on its own), mount `claude` and `codex` at `/claude` and `/codex`:

```bash
cargo run -p agentvfs-cli --features local_sessions -- --mount /claude=claude run 'ls /claude/sessions'
cargo run -p agentvfs-cli --features local_sessions -- --mount /codex=codex run 'ls /codex/sessions/2026/09/27'
```

The directory layout mirrors the directory beneath each session root. A session file such as
`~/.codex/sessions/2026/09/27/rollout-example.jsonl` appears at
`/codex/sessions/2026/09/27/rollout-example/`. Each session directory contains `raw.jsonl`,
`messages.jsonl`, `tool_use.jsonl`, and `thinking.jsonl`. The parsed views contain one JSON object
per line. For example, use `cat /codex/sessions/2026/09/27/rollout-example/messages.jsonl` or
`grep function_call /codex/sessions/2026/09/27/rollout-example/tool_use.jsonl`. The views are generated
from the local source file when read; malformed or unrelated records are skipped. Session content,
including thinking and tool arguments, stays on the local machine.

`agentvfs` is the layer **between the agents and everything they touch**: instead of giving Hermes-on-Temporal (or Claude Code) eight MCP tools + a SQL endpoint + raw S3, give it one workspace where `/work` (scratch), `/s3` (RustFS), `/lake` (the Iceberg lakehouse), `/github`, `/mem`, `/tools` (the ferrousgate tool catalog) are all mounted, and it just `cat`/`grep`/`cp`/`jq`s.

- **`context-primer` ⋈ agentvfs** — the primer's prefetch maps onto "pre-warm the VFS read-cache for the paths I predict the agent will `cat`."
- **`agent-worker` ⋈ agentvfs** — a `vfs_execute(cmdline)` Temporal activity runs commands against the run's workspace; `snapshot`/`restore` map onto Temporal's "carry the workspace across worker restarts" (the workspace *is* part of the agent's durable state).
- **FUSE feature** — `agentvfs mount /mnt/ws` exposes the workspace as a real FUSE filesystem (via the `fuser` crate, TODO), so coding agents that already do bash + file ops (Claude Code, Codex) reach every mount for real.
- **MCP feature** — expose the workspace as an MCP server (via `rmcp`, TODO) — tools `vfs_execute`/`vfs_read`/`vfs_write`/`vfs_list` — so it's available to any MCP client through `ferrousgate`.

## Status / caveats

- **Skeleton.** Real-and-tested: the `Workspace` (mount table, path resolution, `execute`), `RamResource`, `DiskResource`, the pipeline interpreter (pipes, one trailing redirect, globs, basic quoting), the builtins (`cat`, `ls`, `echo`, `grep` (substring, no regex yet), `wc`, `head`, `cp`), the command-override *registry* (and v1 applies it from the first path-ish arg's `(resource, ext)`). TODO: the remote resources; snapshot/restore (needs the `tar` dep); FUSE (`fuser`); MCP (`rmcp`); more builtins (`mv`/`rm`/`mkdir`/`find`/`tail`/`cut`/`sort`/`uniq`/`jq`-ish/`sed`-ish); regex `grep`; a workspace-config TOML (v1 uses `--mount` flags); the long-tail resource catalog; agent-framework adapters (rig/swiftide, OpenAI Agents SDK, etc.).
- `cargo build`/`test`/`clippy -p agentvfs --all-targets -- -D warnings` pass for the `local_sessions` feature (14/14 tests green). **`--features mem` currently fails to build** — not from anything in this crate, but from its `dep:bedrock` requirement: `bedrock` is an unpinned `git` dependency (`github.com/Ptyktos/bedrock`) that is mid-deprecation in favour of `biota`/`sangdb` upstream, and its current default branch has ~34 type errors in `crud.rs` unrelated to agentvfs. `local_sessions` (the sub-feature that actually gates `ClaudeResource`/`CodexResource`) has zero `bedrock` dependency and builds/tests clean on its own — use `--features local_sessions` until `bedrock` is repointed or fixed upstream. Written to the workspace lints (no `unwrap`/`panic!`/`println!`/`dbg!` in non-test code).
- v1 bash is a *small subset* on purpose (pipelines + one redirect + globs + quoting — no subshells/control-flow/env-vars/substitution) — that corpus is exactly what LLMs over-reach with; predictability first.

Apache-2.0.
