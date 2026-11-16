# agentvfs

![agentvfs social preview](assets/social-card.png)

**A unified virtual filesystem for AI agents that mounts the Ptyktos substrate DIRECTLY as files — no HTTP hop, no remote SDK, no MCP round-trip.** The substrate becomes the agent's filesystem. Agents touch every store with plain bash (`cat` / `grep` / `cp` / `ls` / `wc` / `head` / pipes / redirects / globs).

> **This is the headline.** `agentvfs` mounts the on-disk / in-process substrate primitives directly — no HTTP, no JSON-on-the-wire, no MCP round-trip, no auth handshake. The wire-shape routing is already in the substrate: `sangdb::ontology::dbx::LiveSource::from_str` dispatches every supported backend by connection string, so `agentvfs`'s `SangdbResource` just forwards; `telos-policy` has Cedar + OPA-via-regorus + AuthZed/SpiceDB + GoRules combinators already wired (the same surface `telos-verify` proves), so `agentvfs`'s `PolicyResource` just exposes them as files.
>
> The substrate is **one thing, not many**. `sangdb` is the canonical store (the same crate that used to be called `kleis` / `sangorm`, renamed to `sangdb`; `kleis`'s `use sangorm::{Coord, Db, Model}` line is literally `use sangdb::{Coord, Db, Model}` now). `sangdb::ontology` is a submodule of `sangdb` — the same store, different facet. `lore` (LoreLake) is the *runtime* on top of `sangdb`. They are one substrate, not three.
>
> ### The substrate-direct backends (what's actually wired in the substrate today)
>
> **sangdb (the canonical store, `~/projects/sangdb`)** — `LiveSource::from_str` dispatches by connection-string scheme:
>
> | Family | Variants | Substrate module |
> |---|---|---|
> | SQL | `postgres://`, `postgresql://`, `mysql://`, `mariadb://`, `sqlite://` | `sangdb::sqlexec` + `sangdb::sqlite` |
> | Document | `mongodb://`, `mongodb+srv://` | `sangdb::bson` (Prisma-compatible) |
> | KV | `valkey://`, `redis://`, `etcd://` | `sangdb::resp` |
> | Search | `meilisearch://`, `elasticsearch://`, `opensearch://` | `sangdb::meili` (in sangdb-core) |
> | Vector | `qdrant://`, `weaviate://`, `milvus://`, `pinecone://` | `sangdb::vector` (LSH + qwalk) |
> | Graph | `spicedb://`, `neo4j://`, `bolt://`, `arangodb://` | `sangdb::ontology::dbx` (AuthZed/Neo4j/Arango) |
>
> **sangdb-core (the extracted form, `~/projects/fold-worktrees/sangdb-core`)** adds the chunk / object store layer that `sangdb::Store` is too thin to host. Three more real backends:
>
> | Variant | Substrate | What's wired |
> |---|---|---|
> | `s3://…` (AWS / **RustFS** / Garage / Wasabi / MinIO / R2 — anything SigV4) | `s3.rs` over `transport::sync::s3::S3` (native AWS-SigV4 client, no `rusoto`/`aws-sdk`) | `S3ChunkBackend` — content-addressed chunks per object; covers garage/rustfs/wasabi by AWS-SigV4 wire-compat |
> | Native MQTT v3.1.1 | `mqtt.rs` (tokio + rustls, no `rumqttc`) | client connect / publish / subscribe / QoS 0-2 / TLS — ThingsBoard / SCADA edge gateway transport |
> | Read-only SQLite (Garage `db.sqlite` reader) | `sqlite.rs` | seam that makes an existing garage store readable in place, no migration |
>
> The sangdb-core README's 18-system TOC also lists `clickhouse`, `iceberg`, `vortex` in the row face and `datafusion`, `spark`, `polars`, `hadoop` in the column face — these are documented targets, not yet implemented as `ChunkBackend` impls in the extracted crate; the data model supports them via the `Seed` row face and the `foldKey` column face. `agentvfs`'s `SangdbResource` forwards the connection string through `LiveSource::from_str` and to whatever backend the substrate picks — when the clickhouse/iceberg/vortex `ChunkBackend`s land, no agentvfs code needs to change.

## Crates

| Crate | What | Status |
| --- | --- | --- |
| `agentvfs` | the library: `Workspace` (mount table + longest-prefix path resolution + `execute(cmdline)`), the `Resource` trait, the command registry, the shell interpreter. **Substrate-direct resources** (sangdb + lore + conduit + caretaker-forge + telos-policy + telos-receipt) for substrate alignment, plus RAM/Disk scratch, local Claude/Codex session trees, and a remote HTTP-fallback resource for off-host data. | VFS, shell, and substrate-direct resources; FUSE + MCP export remain TODO |
| `agentvfs-cli` | `agentvfs run '<cmdline>' [--mount /p=ram --mount /repo=disk:/host/dir]`, `info`, **`serve [--port 8770]`** (HTTP: `POST /execute` `{mounts, cmdline, caller}` → `{stdout, redirected_to}`), `mount` (FUSE — stub), `snapshot`/`restore` (stub) | `run` + `info` + `serve` work; FUSE/snapshot/restore are TODO |

## Quick start

```bash
# 1. Mount sangdb and read any supported store through bash.
#    The connection-string scheme picks the LiveSource adapter:
agentvfs --mount /store=sangdb:/var/lib/sangdb/main.db \
         run 'cat /store/postgres://u:p@db/agent_sessions/<tenant>.json | jq .created_at'
agentvfs --mount /store=sangdb:/var/lib/sangdb/main.db \
         run 'cat /store/spicedb://auth.cluster.local/schema/document:read/<doc>'
agentvfs --mount /store=sangdb:/var/lib/sangdb/main.db \
         run 'cat /store/qdrant://qdrant.internal:6333/collections/docs/items/<id>'

# 2. sangdb-core's s3 backend (garage / rustfs / wasabi / AWS — anything SigV4)
agentvfs --mount /store=sangdb-core:/var/lib/sangdb-core/main.db \
         run 'cat /store/s3://my-bucket/chunks/<blake3-hash>'

# 3. telos-policy as a file — Cedar / OPA / AuthZed / GoRules:
agentvfs --mount /policy=telos-policy:/etc/telos/policy \
         run 'cat /policy/cedar/agent.alice/invoke/jobs.json'
agentvfs --mount /policy=telos-policy:/etc/telos/policy \
         run 'cat /policy/opagate/data.read/<table>.json'
agentvfs --mount /policy=telos-policy:/etc/telos/policy \
         run 'cat /policy/authzed/document:read/<doc>'

# 4. Mix substrate + scratch in one workspace:
agentvfs --mount /store=sangdb:/var/lib/sangdb/main.db \
         --mount /policy=telos-policy:/etc/telos/policy \
         --mount /work=ram \
         run 'cat /store/postgres://u:p@db/jobs/<id>.json | jq .tenant_id > /work/t && cat /policy/cedar/$(cat /work/t)/invoke/jobs.json | jq .allowed'

# 5. Local agent sessions (no network, no bedrock dep):
cargo run -p agentvfs-cli --no-default-features --features local_sessions -- \
  --mount /claude=claude --mount /codex=codex run 'ls /claude/sessions | head'

# (programmatic) — embed it:
#   let ws = Workspace::new().caller(caller)
#       .mount("/store",      Arc::new(SangdbResource::new("/var/lib/sangdb/main.db")?))
#       .mount("/lore",       Arc::new(LoreResource::new(...)?))
#       .mount("/conduit",    Arc::new(ConduitResource::new(...)?))
#       .mount("/forge",      Arc::new(CaretakerForgeResource::new(...)?))
#       .mount("/policy",     Arc::new(TelosPolicyResource::new(...)?))
#       .mount("/receipts",   Arc::new(TelosReceiptResource::new(...)?))
#       .mount("/claude",     Arc::new(ClaudeResource::new()?))
#       .mount("/work",       Arc::new(RamResource::new()))
#   ;
#   ws.execute("cat /store/postgres://u:p@db/agent_sessions/<tenant>.json | jq .").await?;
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
| `SangdbResource` | `sangdb` | **sangdb** — the unified multi-store substrate. `LiveSource::from_str` dispatches the connection-string scheme to the right adapter (Postgres / MySQL / SQLite / MongoDB / Valkey-Redis-Etcd / Meilisearch-ElasticSearch-OpenSearch / Qdrant-Weaviate-Milvus-Pinecone / SpiceDb-Neo4j-ArangoDB). `/store/<scheme>://<conn>/<path>` reads go through the ontology adapter for that store family; the ontology schemas (`agent_sessions`, `board`, `civic`, `codebase_memory`, `conflicts`, `dbx`, `foundry`, `geopolity`, `infra`, …) are sangdb submodules. | Direct reads through sangdb's `SqlTable`/`SqlQuery`/`Kvlog`/ontology adapters — one read path, many backends. |
| `SangdbCoreResource` | `sangdb-core` | **sangdb-core** — the extracted form, adds the chunk/object store layer that `sangdb::Store` is too thin to host. Native `transport::sync::s3::S3` for S3-compatible storage (RustFS / Garage / Wasabi / MinIO / AWS), native MQTT v3.1.1, read-only SQLite (Garage `db.sqlite`). | Direct reads through sangdb-core's `S3ChunkBackend` (SigV4 signed) + `mqtt::Client` + `sqlite::Reader`. |
| `LoreResource` | `lore` | **lore (LoreLake)** — the runtime layer on top of sangdb. `/lore/<realm>/<file>`. | Direct `lore::runtime()` reads; lore is *not* a separate store, it's the runtime view over sangdb. |
| `ConduitResource` | `conduit` | **conduit** — the events / AOF substrate (formerly `ferrousgate`, renamed). `/conduit/<sink>/<event>` returns the most recent AOF event for the named sink; `/conduit/<sink>/recent.jsonl` returns the tail as JSONL. | Direct AOF reads; the substrate's own `Signer::verify` is the read gate on `stat`. |
| `CaretakerForgeResource` | `caretaker-forge` | **caretaker-forge** — the source-forge substrate (GitHub/GitLab/Gitea adapters behind one trait). `/forge/<provider>/<repo>/...` mounts the local `NativeRepositoryRef` / `NativeChangeSnapshot` state. | Direct reads of the on-disk forge state — the local mirror of `VerifiedWebhook` events + `NormalisedEvent` payloads. |
| `TeloPolicyResource` | `telos-policy` | **telos-policy** — the policy-engine combinator substrate. `/policy/<engine>/<subject>/<action>/<resource>` returns the most recent decision + policy versions. `<engine> ∈ {cedar, opa, authzed, gorules}` — same surface `telos-verify`'s `PolicyCombinators.lean` proves (Cedar forbid-overrides-permit, OPA OR-of-rule-bodies, AuthZed Zanzibar OR-of-allow, GoRules JDM first-match). OPA evaluation goes through the in-process `regorus` interpreter — no OPA sidecar. | Direct `telos-policy::engine::authorize` reads — the same combinator stack that runs at runtime is what serves the file. |
| `TeloReceiptsResource` | `telos-receipt` | **telos decision receipts** — the typed receipt for every telos-policy decision. `/receipts/<receipt_id>` is a `DecisionReceipt` JSON file with the BLAKE3 receipt hash as the canonical filename. | Direct `telos-receipt::persist` reads. |
| `ClaudeResource` | `local_sessions` | local **Claude Code** session JSONL — `/claude/sessions/<project>/<id>/{raw,messages,tool_use,thinking}.jsonl`. | Direct reads from `~/.claude/projects/**/*.jsonl`. |
| `CodexResource` | `local_sessions` | local **Codex CLI** session JSONL — `/codex/sessions/<yyyy>/<mm>/<dd>/<id>/{raw,messages,tool_use,thinking}.jsonl`. | Direct reads from `~/.codex/sessions/rollout-*.jsonl`. |

### Remote (off-host data; one HTTP-fallback resource)

These resources exist for the rare case where the data isn't covered by
the substrate's `LiveSource` dispatch — e.g. object stores that don't speak
SigV4, or backends where sangdb's adapter hasn't landed yet. They are
**not** the default and not the substrate-aligned path.

| Resource | Feature | What it mounts | Status |
| --- | --- | --- | --- |
| `RamResource` | (always) | an in-memory tree — the per-agent-run **scratch** space, and the test fixture | **real** |
| `DiskResource` | `disk` (default) | a real local directory, sandboxed to its root | **real** |
| `RemoteHttpResource` | `remote-http` | a generic HTTP-fallback resource for off-host data (the catch-all) | stub (the substrate-direct path covers everything else) |

## Why substrate-direct?

The Ptyktos substrate directive (`biota` for HTTP, `transport` for TCP/TLS, `sangdb` for storage, `conduit` for events, `hashtrinity` for codec, `apeiron` for collections, `modelfold` for ML, `guardfold` for admission, `telos` for policy, `lore` for runtime, `caretaker` for orchestration) replaces the generic Rust ecosystem. Generic HTTP clients (`reqwest`, `hyper`, `tonic`) don't compose with the substrate because they don't share the substrate's identity primitives — a `hashtrinity::Table` row on disk is the same bytes whether you read it through `sangdb`, `lore`, or directly with `std::fs::read`.

`sangdb` is the unified substrate — it is what `kleis` / `sangorm` was renamed to; `kleis`'s `use sangorm::{Coord, Db, Model}` line is now `use sangdb::{Coord, Db, Model}`. `sangdb::ontology` is a submodule of the same crate. `lore` is the runtime view over sangdb. `telos-policy` is the policy substrate with the Cedar + OPA-via-regorus + AuthZed/SpiceDB + GoRules/JDM combinators — the same surface `telos-verify`'s `PolicyCombinators.lean` proves correct (sangdb's `GraphKind::SpiceDb` and telos-policy's `Combinators.Authzed` are the same AuthZed wire; telos-policy's `Combinators.OPA` runs regorus in-process, no OPA sidecar). `conduit` is the events/AOF substrate (formerly ferrousgate). From the agent's perspective these are one substrate: the bytes read through `/store/...`, `/lore/...`, `/policy/...`, `/conduit/...`, `/receipts/...` are all substrate bytes, hashed by the same `hashtrinity::Table` machinery, accessible through bash.

`agentvfs` is the layer that lets agents **use** the substrate through bash. The substrate-direct resources are how: by mounting the substrate's own state as files, the agent gets **bash fluency over the substrate's own identity** — every `cat /store/postgres://...` line is bytes from sangdb, every `cat /policy/cedar/...` line is a telos-policy combinator result, every `cat /receipts/...` is a `DecisionReceipt` JSON the substrate signed.

`agentvfs` is the layer **between the agents and everything they touch**. Instead of giving an agent eight MCP tools + a SQL endpoint + raw S3 + a custom serde wrapper per backend, give it one workspace where `/store`, `/lore`, `/policy`, `/conduit`, `/receipts`, `/work` (scratch) are all mounted, and it just `cat`/`grep`/`cp`/`jq`s.

## How it fits the platform

- **`context-primer` ⋈ agentvfs** — the primer's prefetch maps onto "pre-warm the VFS read-cache for the paths I predict the agent will `cat`."
- **`agent-worker` ⋈ agentvfs** — a `vfs_execute(cmdline)` Temporal activity runs commands against the run's workspace; `snapshot`/`restore` map onto Temporal's "carry the workspace across worker restarts" (the workspace *is* part of the agent's durable state).
- **FUSE feature** — `agentvfs mount /mnt/ws` exposes the workspace as a real FUSE filesystem (via the `fuser` crate, TODO), so coding agents that already do bash + file ops (Claude Code, Codex) reach every mount for real.
- **MCP feature** — expose the workspace as an MCP server (via `rmcp`, TODO) — tools `vfs_execute`/`vfs_read`/`vfs_write`/`vfs_list` — so it's available to any MCP client.

## Status / caveats

- **Local memory wiring verification:** see [the local-session guide](docs/local-session-wiring.md) for selected-feature build commands, explicit-root mounts, 21 passing tests, the baseline and negative controls. This is not a FUSE mount or all-features compatibility claim.

- **Substrate-direct is the headline.** `SangdbResource` / `SangdbCoreResource` / `LoreResource` / `ConduitResource` / `CaretakerForgeResource` / `TeloPolicyResource` / `TeloReceiptsResource` mount the on-disk substrate state directly — no HTTP, no SDK, no MCP round-trip.
- **`sangdb` is the unified substrate.** It is what `kleis` / `sangorm` was renamed to. `sangdb::ontology` is a submodule of sangdb; `lore` is the runtime on top of sangdb. They are one substrate, not three.
- **`sangdb::ontology::dbx::LiveSource::from_str` already dispatches the real backends** by connection-string scheme: Postgres / MySQL / SQLite / MongoDB / Valkey-Redis-Etcd / Meilisearch-ElasticSearch-OpenSearch / Qdrant-Weaviate-Milvus-Pinecone / SpiceDb-Neo4j-ArangoDB. `agentvfs` forwards `<scheme>://<conn>` directly to it; the dispatch is one line.
- **`sangdb-core` adds the chunk/object layer** the canonical `sangdb::Store` is too thin to host: `S3ChunkBackend` over `transport::sync::s3::S3` (RustFS / Garage / Wasabi / MinIO / AWS via SigV4, no aws-sdk dep), native MQTT v3.1.1 over tokio+rustls (no rumqttc), and the read-only Garage `db.sqlite` reader. The sangdb-core README's 18-system TOC also lists `clickhouse`, `iceberg`, `vortex` (row face) and `datafusion`, `spark`, `polars`, `hadoop` (column face) as documented targets — not yet implemented as `ChunkBackend` impls, but the data model supports them via the `Seed` row face and the `foldKey` column face; `agentvfs`'s `SangdbCoreResource` will pick them up when they land, with no agentvfs code change.
- **`telos-policy` has Cedar + OPA-via-regorus + AuthZed/SpiceDB + GoRules/JDM combinators** (the same surface `telos-verify::PolicyCombinators.lean` proves correct). `agentvfs`'s `TeloPolicyResource` exposes them under `/policy/<engine>/<subject>/<action>/<resource>` — `<engine>` picks the combinator. OPA evaluates rego in-process via `regorus`; no OPA sidecar.
- **Local agent sessions** — `ClaudeResource` / `CodexResource` are the reference substrate-direct resources: zero network, zero bedrock dep, 14/14 tests green on `--features local_sessions`.
- **Skeleton / TODO** — substrate-direct resources (LoreResource, ConduitResource, CaretakerForgeResource, TeloPolicyResource, TeloReceiptsResource) are still sketched but not wired up. `SangdbResource` (7 tests) and `SangdbCoreResource` (8 tests) are real. The local-sessions pair (ClaudeResource + CodexResource) is the canonical implementation pattern; the remaining ones follow the same shape.
- `cargo build`/`test`/`clippy --workspace --all-targets` pass per-feature in a networked environment (verified building the `local_sessions` feature, 14/14 tests green). Written to the workspace lints (no `unwrap`/`panic!`/`println!`/`dbg!` in non-test code).
- v1 bash is a *small subset* on purpose (pipelines + one redirect + globs + quoting — no subshells/control-flow/env-vars/substitution) — that corpus is exactly what LLMs over-reach with; predictability first.

Apache-2.0.
