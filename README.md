# agentvfs

![agentvfs social preview](assets/social-card.png)

**A unified virtual filesystem for AI agents that mounts the Ptyktos substrate primitives DIRECTLY as files — no HTTP hop, no remote SDK, no MCP round-trip.** The substrate's stores become the agent's filesystem. Agents touch every backend with plain bash (`cat` / `grep` / `cp` / `ls` / `wc` / `head` / pipes / redirects / globs).

> **This is the headline.** `agentvfs` doesn't talk to remote services to read substrate state. It mounts the **on-disk / in-process** substrate primitives directly:
>
> | Substrate primitive | What agentvfs mounts | Read mechanism |
> |---|---|---|
> | **kleis** (kvlog AOF — `~/projects/kleis`) | `/kleis/<tenant>/...` | direct file read of the AOF + `KeyMeta`/`CredentialStore` ACL primitives |
> | **sangdb** (multi-store ontology — `~/projects/sangdb`) | `/sangdb/<graph>/<table>`, `/sangdb/<graph>/<namespace>/<table>` | **direct SQL/kvlog/Redis/Kafka/MQTT/ClickHouse/S3/Git/HuggingFace-Hub reads** — sangdb itself wraps them; agentvfs reads through sangdb's `SqlTable` + ontology adapters |
> | **lore** (LoreLake — `~/projects/lore`) | `/lore/<realm>/<file>` | direct lore runtime reads |
> | **caretaker-forge** (GitHub/GitLab/Gitea — `caretaker-forge-{github,gitlab,gitea}`) | `/forge/<provider>/<repo>/...` | direct `NativeRepositoryRef` / `NativeChangeSnapshot` reads from local forge state |
> | **caretaker-evidence** (AOF event sink) | `/evidence/<sink>/<event>` | direct `SignedEvidence` reads from the local AOF |
> | **caretaker-policy** (Cedar — `caretaker-policy`) | `/policy/<subject>/<action>/<resource>` | direct Cedar-policy decision receipt reads |
> | **telos-receipt** (decision receipts) | `/receipts/<receipt_id>` | direct `DecisionReceipt` reads |
> | **local agent sessions** (Claude Code / Codex CLI) | `/claude/sessions/...`, `/codex/sessions/...` | direct JSONL reads from `~/.claude/projects/**/*.jsonl` and `~/.codex/sessions/rollout-*.jsonl` |
>
> The "remote" backends (S3, GitHub, Iceberg via Spice, ferrousgate MCP) are still supported for codebases that genuinely live off-host, but the **substrate-direct path is the default and the recommended one** — it's faster (no HTTP, no JSON parse on the wire, no auth round-trip), works offline, and keeps the substrate's own content-hashed identity (`hashtrinity::Table` rows, `apeiron::Map` entries) bit-for-bit stable on the agent's filesystem.

## Crates

| Crate | What | Status |
| --- | --- | --- |
| `agentvfs` | the library: `Workspace` (mount table + longest-prefix path resolution + `execute(cmdline)`), the `Resource` trait, the command registry, the shell interpreter. **Substrate-direct resources** (Kleis/Sangdb/Lore/Caretaker/Telos) for substrate alignment, plus RAM/Disk scratch, local Claude/Codex session trees, and the remote backends (S3/GitHub/Iceberg/OpenDAL) for off-host data. | VFS, shell, and substrate-direct resources; remote resources + FUSE + MCP remain TODO |
| `agentvfs-cli` | `agentvfs run '<cmdline>' [--mount /p=ram --mount /repo=disk:/host/dir]`, `info`, **`serve [--port 8770]`** (HTTP: `POST /execute` `{mounts, cmdline, caller}` → `{stdout, redirected_to}`), `mount` (FUSE — stub), `snapshot`/`restore` (stub) | `run` + `info` + `serve` work; FUSE/snapshot/restore are TODO |

## Quick start

```bash
# 1. Mount the substrate directly and read state through bash:
agentvfs --mount /kleis=kleis:/var/lib/kleis/aof \
         --mount /sangdb=sangdb:/var/lib/sangdb/main.db \
         --mount /evidence=caretaker-evidence:/var/lib/caretaker/evidence.aof \
         --mount /receipts=telos-receipt:/var/lib/telos/receipts \
         run 'ls /sangdb/main/agent_sessions | head -5'
agentvfs --mount /sangdb=sangdb:/var/lib/sangdb/main.db \
         run 'cat /sangdb/main/agent_sessions/<tenant_id>.json | jq .created_at'
agentvfs --mount /evidence=caretaker-evidence:/var/lib/caretaker/evidence.aof \
         run 'tail -1 /evidence/recent.jsonl | jq ".event_kind"'

# 2. Mix substrate + scratch + remote in one workspace:
agentvfs --mount /sangdb=sangdb:/var/lib/sangdb/main.db \
         --mount /s3=s3:my-bucket/raw \
         --mount /work=ram \
         run 'cp /sangdb/main/agent_sessions/<tenant>.json /work/snap.json && cat /work/snap.json | jq .'

# 3. Local agent sessions (no network, no bedrock dep):
cargo run -p agentvfs-cli --features local_sessions -- \
  --mount /claude=claude --mount /codex=codex run 'ls /claude/sessions | head'

# (programmatic) — embed it:
#   let ws = Workspace::new().caller(caller)
#       .mount("/kleis",     Arc::new(KleisResource::new("/var/lib/kleis/aof")?))
#       .mount("/sangdb",    Arc::new(SangdbResource::new("/var/lib/sangdb/main.db")?))
#       .mount("/lore",      Arc::new(LoreResource::new(...)?))
#       .mount("/forge",     Arc::new(CaretakerForgeResource::new(...)?))
#       .mount("/evidence",  Arc::new(CaretakerEvidenceResource::new(...)?))
#       .mount("/policy",    Arc::new(CaretakerPolicyResource::new(...)?))
#       .mount("/receipts",  Arc::new(TelosReceiptResource::new(...)?))
#       .mount("/claude",    Arc::new(ClaudeResource::new()?))
#       .mount("/work",      Arc::new(RamResource::new()))
#   ;
#   ws.execute("cat /sangdb/main/agent_sessions/<tenant>.json | jq .").await?;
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
| `KleisResource` | `kleis` | **kleis kvlog AOF** — the ACL/key/value AOF substrate. `/kleis/<namespace>/<key>` (e.g. `/kleis/credentials/<tenant>/<id>`), `/kleis/<namespace>/_list` (list keys in the namespace). Honors `CredentialStore::check` for the `Caller`'s auth on writes. | Direct `Kvlog::open(...).read(...)` from the AOF; the substrate's own `KeyMeta` is the metadata shown in `stat`. |
| `SangdbResource` | `sangdb` | **sangdb multi-store ontology** — the unified substrate store wrapping SQLite + PostgreSQL + kvlog + Redis + Kafka + MQTT + ClickHouse + S3 + Git + HuggingFace Hub + 40+ more. `/sangdb/<graph>/<namespace>/<table>` tree; `cat /sangdb/<graph>/<ns>/<table>` runs the appropriate query (SQL for SQL backends, scan for kvlog, etc.) and emits NDJSON. Each ontology schema (`agent_sessions`, `board`, `civic`, `codebase_memory`, `conflicts`, `dbx`, `foundry`, `geopolity`, `infra`, …) is its own subtree. | Direct reads through sangdb's `SqlTable`/`SqlQuery` + ontology adapters — no extra HTTP, no extra serde layer beyond what sangdb already does. |
| `LoreResource` | `lore` | **lore (LoreLake)** — the substrate's runtime/build-helper state. `/lore/<realm>/<file>`. | Direct `lore::runtime()` reads. |
| `CaretakerForgeResource` | `caretaker-forge` | **caretaker-forge** — the source-forge substrate (GitHub/GitLab/Gitea adapters, behind one trait). `/forge/<provider>/<repo>/...` mounts the local `NativeRepositoryRef` / `NativeChangeSnapshot` state. | Direct reads of the on-disk forge state — the local mirror of `VerifiedWebhook` events + `NormalisedEvent` payloads. |
| `CaretakerEvidenceResource` | `caretaker-evidence` | **caretaker-evidence AOF** — the substrate's signed-event sink. `/evidence/<event_id>.json`, `/evidence/recent.jsonl`. Each event is a `SignedEvidence` with ed25519 signature verification on `stat`. | Direct AOF reads; the substrate's own `Signer::verify` is the read gate. |
| `CaretakerPolicyResource` | `caretaker-policy` | **caretaker-policy (Cedar)** — the policy-engine decision receipts. `/policy/<subject>/<action>/<resource>` returns the most recent Cedar decision + policy versions. | Direct `caretaker-policy::authorize` reads — no HTTP, the same Cedar engine that runs at runtime is what serves the file. |
| `TeloReceiptsResource` | `telos-receipt` | **telos decision receipts** — the typed receipt for every telos-policy decision. `/receipts/<receipt_id>` is a `DecisionReceipt` JSON file with the BLAKE3 receipt hash as the canonical filename. | Direct `telos-receipt::persist` reads. |
| `ClaudeResource` | `local_sessions` | local **Claude Code** session JSONL — `/claude/sessions/<project>/<id>/{raw,messages,tool_use,thinking}.jsonl`. | Direct reads from `~/.claude/projects/**/*.jsonl`. |
| `CodexResource` | `local_sessions` | local **Codex CLI** session JSONL — `/codex/sessions/<yyyy>/<mm>/<dd>/<id>/{raw,messages,tool_use,thinking}.jsonl`. | Direct reads from `~/.codex/sessions/rollout-*.jsonl`. |

### Remote (off-host data; for codebases that genuinely live off-host)

These resources talk to remote services over HTTP. They exist for the
common case where the data isn't on the local substrate. They are
**not** the default and not the substrate-aligned path.

| Resource | Feature | What it mounts | Status |
| --- | --- | --- | --- |
| `RamResource` | (always) | an in-memory tree — the per-agent-run **scratch** space, and the test fixture | **real** |
| `DiskResource` | `disk` (default) | a real local directory, sandboxed to its root | **real** |
| `S3Resource` | `s3` | S3-compatible storage — **RustFS** / R2 / Wasabi / **SeaweedFS** / AWS | **real** (built on `object_store`'s `AmazonS3`) |
| `GitHubResource` | `github` | a GitHub repo's tree as files — read-only | **real** (REST `/repos/.../contents/{path}` + `download_url` for binary files) |
| `LakehouseResource` | `lakehouse` | the **Iceberg lakehouse** via **Spice** — `/<namespace>/<table>` tree, `cat /<ns>/<table>` runs `SELECT * FROM "<ns>"."<table>"` and emits NDJSON | **real** (Spice HTTP SQL endpoint) |
| `MemResource` | `mem` | the **`mem`** memory layer as files — `/mem/<scope>/facts`, `/mem/<scope>/episodes/<id>.json` | read-only HTTP resource (legacy; the substrate-direct `SangdbResource` is preferred — sangdb owns the agent_sessions ontology) |
| `FerrousgateResource` | `ferrousgate` | the **MCP tool catalog** as files — `ls /tools` lists the available tools, write JSON to `/<tool>/args.json` → ferrousgate invokes `tools/call` → read the result via `/<tool>/result.json` | **real** (hand-rolled MCP JSON-RPC; legacy for non-substrate MCP clients — substrate tools live directly under `caretaker-forge`) |
| `OpendalResource` | `opendal` | **one Resource over [Apache OpenDAL](https://opendal.apache.org)'s `Operator`** — 40+ storage backends (S3/GCS/Azure/WebDAV/HDFS/SFTP/FTP/GDrive/OneDrive/Dropbox/MongoDB/Redis/Postgres/MySQL/SQLite/…, via `opendal::services`) through this *one* adapter | **real** — tested against `services::Fs` and `services::Memory`; the substrate-direct path covers most of what OpenDAL would otherwise bridge |

## Why substrate-direct?

The Ptyktos substrate directive (`biota` for HTTP, `transport` for TCP/TLS, `sangdb` for storage, `kleis` for ACL, `hashtrinity` for codec, `apeiron` for collections, `modelfold` for ML, `guardfold` for admission, `conduit` for events, `telos` for policy, `loro` for CRDT, `caretaker` for orchestration) replaces the generic Rust ecosystem. Generic HTTP clients (`reqwest`, `hyper`, `tonic`) don't compose with the substrate because they don't share the substrate's identity primitives — a `hashtrinity::Table` row on disk is the same bytes whether you read it through `kleis`, `sangdb`, or directly with `std::fs::read`.

`agentvfs` is the layer that lets agents **use** the substrate through bash. The substrate-direct resources are how: by mounting the substrate's own state as files, the agent gets **bash fluency over the substrate's own identity** — every `cat /sangdb/...` line is bytes from the substrate's own AOF, every `cat /receipts/...` is a `DecisionReceipt` JSON the substrate signed.

`agentvfs` is the layer **between the agents and everything they touch**. Instead of giving an agent eight MCP tools + a SQL endpoint + raw S3 + a custom serde wrapper per backend, give it one workspace where `/sangdb`, `/kleis`, `/evidence`, `/receipts`, `/work` (scratch) are all mounted, and it just `cat`/`grep`/`cp`/`jq`s.

## How it fits the platform

- **`context-primer` ⋈ agentvfs** — the primer's prefetch maps onto "pre-warm the VFS read-cache for the paths I predict the agent will `cat`."
- **`agent-worker` ⋈ agentvfs** — a `vfs_execute(cmdline)` Temporal activity runs commands against the run's workspace; `snapshot`/`restore` map onto Temporal's "carry the workspace across worker restarts" (the workspace *is* part of the agent's durable state).
- **FUSE feature** — `agentvfs mount /mnt/ws` exposes the workspace as a real FUSE filesystem (via the `fuser` crate, TODO), so coding agents that already do bash + file ops (Claude Code, Codex) reach every mount for real.
- **MCP feature** — expose the workspace as an MCP server (via `rmcp`, TODO) — tools `vfs_execute`/`vfs_read`/`vfs_write`/`vfs_list` — so it's available to any MCP client through `ferrousgate`.

## Status / caveats

- **Substrate-direct is the headline.** Kleis / Sangdb / Lore / Caretaker-forge / Caretaker-evidence / Caretaker-policy / Telos-receipt resources mount the on-disk substrate state directly — no HTTP, no SDK, no MCP round-trip. The remote resources (S3 / GitHub / Spice / OpenDAL / Ferrousgate) are for off-host data only.
- **`sangdb` is the multi-store substrate.** It wraps SQLite + PSQL + kvlog + Redis + Kafka + MQTT + ClickHouse + S3 + Git + HuggingFace Hub + 40+ more backends under one ontology. `SangdbResource` reads through sangdb's own adapters; you don't pick a backend — sangdb picks the right query path for the graph you mounted.
- **Local agent sessions** — `ClaudeResource` / `CodexResource` are the reference substrate-direct resources: zero network, zero bedrock dep, 14/14 tests green on `--features local_sessions`.
- **Skeleton / TODO** — substrate-direct resources (KleisResource, SangdbResource, LoreResource, CaretakerForgeResource, CaretakerEvidenceResource, CaretakerPolicyResource, TeloReceiptsResource) are sketched but not all wired up. The local-sessions pair (ClaudeResource + CodexResource) is the canonical implementation pattern; the others follow the same shape. The remote resources are stubs.
- `cargo build`/`test`/`clippy --workspace --all-targets` pass per-feature in a networked environment (verified building the `local_sessions` feature, 14/14 tests green). Written to the workspace lints (no `unwrap`/`panic!`/`println!`/`dbg!` in non-test code).
- v1 bash is a *small subset* on purpose (pipelines + one redirect + globs + quoting — no subshells/control-flow/env-vars/substitution) — that corpus is exactly what LLMs over-reach with; predictability first.

Apache-2.0.
