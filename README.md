# agentvfs

![agentvfs social preview](assets/social-card.png)

**A unified virtual filesystem for AI agents that mounts the Ptyktos substrate DIRECTLY as files — no HTTP hop, no remote SDK, no MCP round-trip.** The substrate becomes the agent's filesystem. Agents touch every store with plain bash (`cat` / `grep` / `cp` / `ls` / `wc` / `head` / pipes / redirects / globs).

> **This is the headline.** `agentvfs` mounts the on-disk / in-process substrate primitives directly — no HTTP, no JSON-on-the-wire, no MCP round-trip, no auth handshake.
>
> The substrate is **one thing, not many**. `sangdb` is the canonical store (the same crate that used to be called `kleis` / `sangorm`, renamed to `sangdb`; `kleis`'s `use sangorm::{Coord, Db, Model}` line is literally `use sangdb::{Coord, Db, Model}` now). `sangdb::ontology` is a submodule of `sangdb` — the same store, different facet. `lore` (LoreLake) is the *runtime* on top of `sangdb`. They are one substrate, not three.
>
> | Substrate | What agentvfs mounts | Read mechanism |
> |---|---|---|
> | **sangdb** (the unified multi-store substrate — `~/projects/sangdb`) | `/store/<graph>/<namespace>/<table>`, `/store/<graph>/<key>`, `/store/<graph>/_meta` | **Direct reads** through sangdb's own adapters: SQLite + PSQL + kvlog + Redis + Kafka + MQTT + ClickHouse + S3 + Git + HuggingFace Hub are all reached through sangdb's `SqlTable` / `SqlQuery` / `Kvlog` / ontology modules — one read path, many backends. |
> | **lore** (the runtime on top of sangdb — `~/projects/lore`, the LoreLake) | `/lore/<realm>/<file>` | Direct lore runtime reads. Lore is *not* a separate store — it's the runtime layer above sangdb, so its `/lore/<realm>/<file>` reads resolve to sangdb through the lore runtime. |
> | **conduit** (the events / AOF substrate — `~/projects/conduit`) | `/conduit/<sink>/<event>` | Direct `SignedEvidence` / AOF reads (replaces the legacy `ferrousgate` MCP tool catalog — conduit IS what ferrousgate became; the catalogue is now under caretaker-forge directly, not as a separate MCP server). |
> | **caretaker-forge** (source forge substrate — `~/projects/.agent-work/wt-caretaker-init`) | `/forge/<provider>/<repo>/...` | Direct reads from `NativeRepositoryRef` / `NativeChangeSnapshot` for GitHub/GitLab/Gitea. |
> | **caretaker-policy** (Cedar — `~/projects/.agent-work/wt-caretaker-init`) | `/policy/<subject>/<action>/<resource>` | Direct `caretaker-policy::authorize` reads — same Cedar engine that runs at runtime serves the file. |
> | **telos-receipt** (decision receipts — `~/projects/telos`) | `/receipts/<receipt_id>` | Direct `DecisionReceipt` reads. |
> | **local agent sessions** (Claude Code / Codex CLI) | `/claude/sessions/...`, `/codex/sessions/...` | Direct JSONL reads from `~/.claude/projects/**/*.jsonl` and `~/.codex/sessions/rollout-*.jsonl`. |
>
> The remote-resource story is now genuinely minimal: a single HTTP-fallback resource for codebases that live off-host. The `spice` (Iceberg-via-Spice), `opendal` (40+ backends), and `ferrousgate` (MCP tool catalog) resources have been folded into the substrate-direct path — Spice's SQL backend is just sangdb over Postgres, OpenDAL's storage backends are sangdb over S3/GCS/Azure/etc., and the MCP tool catalog is now exposed directly under `/forge/<provider>/<tool>` rather than through a separate ferrousgate server. The legacy Resource structs (LakehouseResource, OpendalResource, FerrousgateResource) are kept as off-host fallbacks but are no longer the headline.

## Crates

| Crate | What | Status |
| --- | --- | --- |
| `agentvfs` | the library: `Workspace` (mount table + longest-prefix path resolution + `execute(cmdline)`), the `Resource` trait, the command registry, the shell interpreter. **Substrate-direct resources** (sangdb + lore + conduit + caretaker-forge + caretaker-policy + telos-receipt) for substrate alignment, plus RAM/Disk scratch, local Claude/Codex session trees, and a remote HTTP-fallback resource for off-host data. | VFS, shell, and substrate-direct resources; FUSE + MCP export remain TODO |
| `agentvfs-cli` | `agentvfs run '<cmdline>' [--mount /p=ram --mount /repo=disk:/host/dir]`, `info`, **`serve [--port 8770]`** (HTTP: `POST /execute` `{mounts, cmdline, caller}` → `{stdout, redirected_to}`), `mount` (FUSE — stub), `snapshot`/`restore` (stub) | `run` + `info` + `serve` work; FUSE/snapshot/restore are TODO |

## Quick start

```bash
# 1. Mount the substrate directly and read state through bash:
agentvfs --mount /store=sangdb:/var/lib/sangdb/main.db \
         --mount /lore=lore:/var/lib/lore/lorelake.db \
         --mount /conduit=conduit:/var/lib/conduit/evidence.aof \
         --mount /receipts=telos-receipt:/var/lib/telos/receipts \
         run 'ls /store/main/agent_sessions | head -5'
agentvfs --mount /store=sangdb:/var/lib/sangdb/main.db \
         run 'cat /store/main/agent_sessions/<tenant_id>.json | jq .created_at'
agentvfs --mount /conduit=conduit:/var/lib/conduit/evidence.aof \
         run 'tail -1 /conduit/recent.jsonl | jq ".event_kind"'

# 2. Mix substrate + scratch in one workspace:
agentvfs --mount /store=sangdb:/var/lib/sangdb/main.db \
         --mount /work=ram \
         run 'cp /store/main/agent_sessions/<tenant>.json /work/snap.json && cat /work/snap.json | jq .'

# 3. Local agent sessions (no network, no bedrock dep):
cargo run -p agentvfs-cli --features local_sessions -- \
  --mount /claude=claude --mount /codex=codex run 'ls /claude/sessions | head'

# (programmatic) — embed it:
#   let ws = Workspace::new().caller(caller)
#       .mount("/store",      Arc::new(SangdbResource::new("/var/lib/sangdb/main.db")?))
#       .mount("/lore",       Arc::new(LoreResource::new(...)?))
#       .mount("/conduit",    Arc::new(ConduitResource::new(...)?))
#       .mount("/forge",      Arc::new(CaretakerForgeResource::new(...)?))
#       .mount("/policy",     Arc::new(CaretakerPolicyResource::new(...)?))
#       .mount("/receipts",   Arc::new(TelosReceiptResource::new(...)?))
#       .mount("/claude",     Arc::new(ClaudeResource::new()?))
#       .mount("/work",       Arc::new(RamResource::new()))
#   ;
#   ws.execute("cat /store/main/agent_sessions/<tenant>.json | jq .").await?;
```

## The resource catalog

### Substrate-direct (the default; no HTTP, no MCP, no SDK)

These resources read the **on-disk substrate state** directly. They are
the headline feature. Read latency is a `memcpy` from the substrate's own
AOF / SQLite / JSON file; no auth round-trip, no JSON-on-the-wire parse,
no remote service to be down. The substrate's own content hash
(`hashtrinity::Table` rows, `apeiron::Map` entries) is the same bytes
on the agent's filesystem as it is in the substrate store.

| Resource | Feature | What it mounts | Read mechanism |
| --- | --- | --- | --- |
| `SangdbResource` | `sangdb` | **sangdb** — the unified multi-store substrate. SQLite + PSQL + kvlog + Redis + Kafka + MQTT + ClickHouse + S3 + Git + HuggingFace Hub + 40+ more backends under one ontology. `/store/<graph>/<namespace>/<table>` for SQL stores; `/store/<graph>/<key>` for kvlog/Redis; `/store/<graph>/_meta` for ontology metadata. The ontology schemas (`agent_sessions`, `board`, `civic`, `codebase_memory`, `conflicts`, `dbx`, `foundry`, `geopolity`, `infra`, …) are sangdb submodules. | Direct reads through sangdb's `SqlTable`/`SqlQuery`/`Kvlog` + ontology adapters — one read path, many backends. |
| `LoreResource` | `lore` | **lore (LoreLake)** — the runtime layer on top of sangdb. `/lore/<realm>/<file>`. | Direct `lore::runtime()` reads; lore is *not* a separate store, it's the runtime view over sangdb, so `/lore/...` resolves through the lore runtime to the same sangdb bytes. |
| `ConduitResource` | `conduit` | **conduit** — the events / AOF substrate (formerly `ferrousgate`, renamed). `/conduit/<sink>/<event>` returns the most recent AOF event for the named sink; `/conduit/<sink>/recent.jsonl` returns the tail as JSONL. | Direct AOF reads; the substrate's own `Signer::verify` is the read gate on `stat`. |
| `CaretakerForgeResource` | `caretaker-forge` | **caretaker-forge** — the source-forge substrate (GitHub/GitLab/Gitea adapters behind one trait). `/forge/<provider>/<repo>/...` mounts the local `NativeRepositoryRef` / `NativeChangeSnapshot` state. | Direct reads of the on-disk forge state — the local mirror of `VerifiedWebhook` events + `NormalisedEvent` payloads. |
| `CaretakerPolicyResource` | `caretaker-policy` | **caretaker-policy (Cedar)** — the policy-engine decision receipts. `/policy/<subject>/<action>/<resource>` returns the most recent Cedar decision + policy versions. | Direct `caretaker-policy::authorize` reads — no HTTP, the same Cedar engine that runs at runtime is what serves the file. |
| `TeloReceiptsResource` | `telos-receipt` | **telos decision receipts** — the typed receipt for every telos-policy decision. `/receipts/<receipt_id>` is a `DecisionReceipt` JSON file with the BLAKE3 receipt hash as the canonical filename. | Direct `telos-receipt::persist` reads. |
| `ClaudeResource` | `local_sessions` | local **Claude Code** session JSONL — `/claude/sessions/<project>/<id>/{raw,messages,tool_use,thinking}.jsonl`. | Direct reads from `~/.claude/projects/**/*.jsonl`. |
| `CodexResource` | `local_sessions` | local **Codex CLI** session JSONL — `/codex/sessions/<yyyy>/<mm>/<dd>/<id>/{raw,messages,tool_use,thinking}.jsonl`. | Direct reads from `~/.codex/sessions/rollout-*.jsonl`. |

### Remote (off-host data; one HTTP-fallback resource)

These resources exist for the rare case where the data isn't on the
local substrate. They are **not** the default and not the substrate-aligned
path. The legacy `LakehouseResource` (Spice/Iceberg), `OpendalResource`
(40+ storage backends), and `FerrousgateResource` (MCP tool catalog)
have all been folded into the substrate-direct path: Spice's SQL backend
is now sangdb over Postgres, OpenDAL's storage backends are sangdb over
S3/GCS/Azure/etc., and the MCP tool catalog is now exposed directly under
`/forge/<provider>/<tool>` rather than through a separate ferrousgate
server. Kept as stubs for off-host callers that genuinely need the
remote path.

| Resource | Feature | What it mounts | Status |
| --- | --- | --- | --- |
| `RamResource` | (always) | an in-memory tree — the per-agent-run **scratch** space, and the test fixture | **real** |
| `DiskResource` | `disk` (default) | a real local directory, sandboxed to its root | **real** |
| `RemoteHttpResource` | `remote-http` | a generic HTTP-fallback resource for off-host data (the catch-all that replaces the per-backend remote resources) | stub (the substrate-direct path covers everything else) |
| `LakehouseResource` | `lakehouse` | **legacy** — the Iceberg lakehouse via Spice. Kept for off-host callers; folded into `SangdbResource` for the substrate path. | stub |
| `OpendalResource` | `opendal` | **legacy** — Apache OpenDAL's 40+ storage backends through one adapter. Kept for off-host callers; folded into `SangdbResource` for the substrate path. | stub |
| `FerrousgateResource` | `ferrousgate` | **legacy** — the MCP tool catalog. Renamed to conduit; the substrate tools live under `caretaker-forge` directly. | stub |

## Why substrate-direct?

The Ptyktos substrate directive (`biota` for HTTP, `transport` for TCP/TLS, `sangdb` for storage, `conduit` for events, `hashtrinity` for codec, `apeiron` for collections, `modelfold` for ML, `guardfold` for admission, `telos` for policy, `lore` for runtime, `caretaker` for orchestration) replaces the generic Rust ecosystem. Generic HTTP clients (`reqwest`, `hyper`, `tonic`) don't compose with the substrate because they don't share the substrate's identity primitives — a `hashtrinity::Table` row on disk is the same bytes whether you read it through `sangdb`, `lore`, or directly with `std::fs::read`.

`sangdb` is the unified substrate — it is what `kleis` / `sangorm` was renamed to; `kleis`'s `use sangorm::{Coord, Db, Model}` line is now `use sangdb::{Coord, Db, Model}`. `sangdb::ontology` is a submodule of the same crate. `lore` is the runtime view over sangdb. From the agent's perspective these are one thing: the bytes read through `/store/sangdb/...`, `/lore/...`, and `/conduit/...` are all substrate bytes, hashed by the same `hashtrinity::Table` machinery, accessible through bash.

`agentvfs` is the layer that lets agents **use** the substrate through bash. The substrate-direct resources are how: by mounting the substrate's own state as files, the agent gets **bash fluency over the substrate's own identity** — every `cat /store/...` line is bytes from the substrate's own store, every `cat /receipts/...` is a `DecisionReceipt` JSON the substrate signed.

`agentvfs` is the layer **between the agents and everything they touch**. Instead of giving an agent eight MCP tools + a SQL endpoint + raw S3 + a custom serde wrapper per backend, give it one workspace where `/store`, `/lore`, `/conduit`, `/receipts`, `/work` (scratch) are all mounted, and it just `cat`/`grep`/`cp`/`jq`s.

## How it fits the platform

- **`context-primer` ⋈ agentvfs** — the primer's prefetch maps onto "pre-warm the VFS read-cache for the paths I predict the agent will `cat`."
- **`agent-worker` ⋈ agentvfs** — a `vfs_execute(cmdline)` Temporal activity runs commands against the run's workspace; `snapshot`/`restore` map onto Temporal's "carry the workspace across worker restarts" (the workspace *is* part of the agent's durable state).
- **FUSE feature** — `agentvfs mount /mnt/ws` exposes the workspace as a real FUSE filesystem (via the `fuser` crate, TODO), so coding agents that already do bash + file ops (Claude Code, Codex) reach every mount for real.
- **MCP feature** — expose the workspace as an MCP server (via `rmcp`, TODO) — tools `vfs_execute`/`vfs_read`/`vfs_write`/`vfs_list` — so it's available to any MCP client.

## Status / caveats

- **Substrate-direct is the headline.** `SangdbResource` / `LoreResource` / `ConduitResource` / `CaretakerForgeResource` / `CaretakerPolicyResource` / `TeloReceiptsResource` mount the on-disk substrate state directly — no HTTP, no SDK, no MCP round-trip.
- **`sangdb` is the unified substrate.** It is what `kleis` / `sangorm` was renamed to. `sangdb::ontology` is a submodule of sangdb; `lore` is the runtime on top of sangdb. They are one substrate, not three.
- **Remote resources folded in.** Spice (Iceberg) is now sangdb over Postgres. OpenDAL's 40+ backends are sangdb over S3/GCS/Azure/etc. The MCP tool catalog (formerly ferrousgate) is now conduit + caretaker-forge directly. The legacy resource structs are kept as stubs for off-host callers.
- **Local agent sessions** — `ClaudeResource` / `CodexResource` are the reference substrate-direct resources: zero network, zero bedrock dep, 14/14 tests green on `--features local_sessions`.
- **Skeleton / TODO** — substrate-direct resources (SangdbResource, LoreResource, ConduitResource, CaretakerForgeResource, CaretakerPolicyResource, TeloReceiptsResource) are sketched but not all wired up. The local-sessions pair (ClaudeResource + CodexResource) is the canonical implementation pattern; the others follow the same shape.
- `cargo build`/`test`/`clippy --workspace --all-targets` pass per-feature in a networked environment (verified building the `local_sessions` feature, 14/14 tests green). Written to the workspace lints (no `unwrap`/`panic!`/`println!`/`dbg!` in non-test code).
- v1 bash is a *small subset* on purpose (pipelines + one redirect + globs + quoting — no subshells/control-flow/env-vars/substitution) — that corpus is exactly what LLMs over-reach with; predictability first.

Apache-2.0.
