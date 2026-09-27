# agentvfs

![agentvfs social preview](assets/social-card.png)

A virtual filesystem and small shell interpreter for agent workspaces. `Workspace` mounts `Resource` implementations by path; `agentvfs-cli` accepts `--mount /path=spec` for the resource types implemented in its `build_resource` function. `agentvfs mount` (FUSE) and MCP export are not implemented.

## Working and prototype surfaces

| Surface | Status |
| --- | --- |
| RAM and local disk | Working VFS resources; `ram` and `disk:` are CLI mount specs. |
| Claude and Codex local sessions | Resource source exists, but is not exported by the current `resources.rs` or wired into the CLI. Codex reasoning may be encrypted-only. |
| Other CLI backends | See `crates/agentvfs-cli/src/main.rs::build_resource` for the supported specs and their feature gates. |
| `SangdbResource` (`sangdb` feature) | Prototype over an **agentvfs-defined** `sangdb_store::Store` trait; tests use `InMemoryStore`. No production sangdb store adapter, `LiveSource` dispatch, or CLI mount has been demonstrated. |
| `SangdbCoreResource` (`sangdb` feature) | Prototype over an **agentvfs-defined** `chunk_store::ChunkStore` trait; tests use `InMemoryChunkStore`. No adapter to upstream `sangdb-core::ChunkBackend`, S3, MQTT, SQLite, or CLI mount has been demonstrated. |
| `ArtifactsResource` (`artifacts` feature) | Working read + staged publish over conduit's artifact server: `--mount /artifacts=artifacts:http://127.0.0.1:8181:$CONDUIT_SERVICE_TOKEN`; `cat /artifacts/artifacts/<id>/raw` reads content, `cp spec.json /artifacts/uploads/new` → `cp file /artifacts/uploads/<id>/bytes/0` → `cp commit.json /artifacts/uploads/<id>/commit` publishes. Verified end-to-end against the local catalog server. |
| LoreLake, Conduit, CaretakerForge, telos-policy, telos-receipt | Integration targets, **not** working agentvfs mounts. No `lore::runtime()` or decision/receipt adapter is wired here. |

The upstream `sangdb::ontology::dbx::LiveSource` scheme parser and upstream `sangdb-core::S3ChunkBackend` are separate from agentvfs's prototype traits. A recognized URL scheme is not evidence of a working connection or file read. Apache Spice SQL/Iceberg is distinct from SpiceDB/AuthZed graph authorization. Formal policy combinator models are not evidence that an engine is reachable through this VFS.

Do not put database URLs, passwords, tokens, or other credentials in VFS paths or CLI commands: paths and errors may be logged. `VPath` normalizes repeated slashes, including `://`; URL-shaped virtual paths are not a supported connection interface. A production adapter needs an out-of-band connection configuration, explicit authorization, a verified backend read, and a CLI constructor before its mount can be advertised.

## Quick start

```bash
# Limit to implemented local mounts (the default build currently fails in sibling transport):
cargo run -p agentvfs-cli --no-default-features --features disk -- \
  --mount /work=ram run 'echo hello > /work/hello'
cargo run -p agentvfs-cli --no-default-features --features disk -- \
  --mount /repo=disk:/absolute/path run 'cat /repo/README.md'
```

The `run` shell is intentionally a subset, not a system shell: do not assume subshells, command substitution, or arbitrary external commands work. `serve` exposes an HTTP `POST /execute` endpoint; this is a separate, networked surface and does not imply substrate-direct storage access. `snapshot`/`restore` and FUSE have their own implementation status in the CLI; consult its help/source before deploying.

## Test matrix

`tests/run.sh unit` runs Rust unit tests (including the mock-backed sangdb tests) and black-box CLI regression tests. `tests/run.sh docker` builds a disk-only CLI, packages the host-built Linux binary in a distroless container, and tests its authenticated HTTP `/execute` route against a read-only fixture. `tests/run.sh load` additionally requires locally installed k6 (`tests/load.js`, p95 < 1s on this small fixture); `tests/run.sh bench` requires spbench and measures a separate cold-process CLI baseline. The Docker image is a **local test image**, not a reproducible from-source production image: sibling path dependencies prevent an isolated image build. No test here starts PostgreSQL/S3 or validates a sangdb adapter.

Local run: 20 Rust library tests passed; 7 black-box checks passed against the container (2 CLI, 5 HTTP); spbench cold CLI median estimate 6.38 ms (10 runs); k6 4 VUs / 15 s: 588 requests, 0 failures, p95 2.63 ms. These figures are for the RAM/disk fixture, **not** sangdb or production throughput. The default-feature CLI build failed in the sibling `transport/src/edge_proxy.rs` checkout (unclosed delimiter); the disk-only build succeeded.

Set `AGENTVFS_HTTP_TOKEN` to a test-only value; the test server binds only to loopback on the host. Never expose `/execute` to untrusted users: requests can supply `disk:` mount roots. Neither HTTP token authentication nor the read-only test fixture is a general filesystem sandbox.

## Next integration gate

For one substrate mount, implement an adapter against an actual upstream store/backend; test a read against that implementation (not only an in-memory agentvfs trait double); construct it from a safe, credential-free CLI spec; verify VPath and authorization behavior. Until then the two substrate resource structs are experimental library interfaces, not production mounts.

Apache-2.0.
