# agentvfs

![agentvfs](assets/social-card.png)

> **Preview build.** Research code, not published to crates.io (`publish = false`), no stability, compatibility or support guarantee, results not peer reviewed.

A virtual filesystem for AI agents. Mount several backends (RAM scratch space, a local directory,
local Claude Code / Codex session transcripts, and feature-gated stores) into one workspace and let an
agent reach all of them with plain bash-style commands (`cat`, `grep`, `cp`, `ls`, `wc`, `head`, pipes,
one redirect, globs).

This repository holds the library and a small CLI. It does not make performance, accuracy or safety
claims; none are measured here.

## Crates

| Crate | What |
| --- | --- |
| `agentvfs` | The library: `Workspace` (mount table, longest-prefix path resolution, `execute(cmdline)`), the `Resource` trait, a command registry, and a small pipeline interpreter (`cmd \| cmd > path`, globs, quoting). Includes snapshot/restore plumbing. |
| `agentvfs-cli` | `agentvfs run '<cmdline>' [--mount /p=ram --mount /repo=disk:/host/dir]`, `info`, and `serve` (a small HTTP endpoint, `POST /execute`). `mount` (FUSE), `snapshot` and `restore` are stubs. |

## Resources

| Resource | Feature | State |
| --- | --- | --- |
| `RamResource` | always | implemented |
| `DiskResource` | `disk` (default) | implemented; sandboxed to its root |
| `ClaudeResource`, `CodexResource` | `local_sessions` | implemented; read-only views of local session JSONL, no network |
| `S3` (via `object_store`) | `s3` | implemented |
| `mem` HTTP resource | `mem` | implemented, read-only |
| `iotadb` | `iotadb` | forwards a connection string to an external store layer |
| GitHub, lakehouse, MCP-catalog, FUSE, MCP export | `github`, `lakehouse`, `ferrousgate`, `fuse`, `mcp` | stubs / TODO |

The shell is a deliberately small bash subset: pipelines, one redirect, globs and quoting. There are no
subshells, control flow, environment variables or substitution.

## Managed workspace context

For an authenticated orchestrator serving a single workspace, `serve --fixed-mounts` uses the mount table supplied at startup via the existing configuration or top-level mount options. Each request receives a fresh workspace. A request that attempts to supply mounts receives HTTP 403. Persistent mounts must belong to the workspace served by that instance. The existing orchestrator credential is required.

An agent can redirect tool output to its assigned results directory and request individual byte ranges from a saved result with `page /results/output 0 4096`. The maximum page is 65,536 bytes. RAM and disk implement paging. Other resources report unsupported until they implement bounded reads. The file contains the original bytes. The HTTP text response renders bytes as lossy UTF-8. RAM lasts for one HTTP request. Use an assigned persistent mount when reading across requests.

This addresses the host-defined mount and selective-context patterns in [Strands Shell](https://github.com/strands-agents/shell) and [Stash](https://github.com/strands-agents/stash). The host remains responsible for OS isolation and tenant access to persistent storage.

## Build

```bash
cargo build --workspace
cargo test --workspace
cargo test -p agentvfs --features local_sessions
```

The default build (`disk`) needs only crates.io and the public git dependencies listed in
`Cargo.toml` / `Cargo.lock`. Optional features that mount other systems expect those systems to be
reachable at run time. Dependency licences are listed in
[`THIRD-PARTY-LICENSES.md`](THIRD-PARTY-LICENSES.md).

## Licence and attribution

Apache-2.0, see [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE). Prior work this design draws on is listed in [`ATTRIBUTION.md`](ATTRIBUTION.md). Security reports:
[`SECURITY.md`](SECURITY.md). Contributing: [`CONTRIBUTING.md`](CONTRIBUTING.md).

### Save a tool result and reopen it

Start one authenticated sidecar per workspace with `serve --fixed-mounts --results-dir /absolute/results`.
Give it an existing private directory on a filesystem that supports hard links and survives sidecar restarts.
Keep this directory outside caller-writable mounts, including aliases and symlinks. The host owns
its storage quota and retention. Its orchestrator bearer grants access to all results in that workspace.

Send `{"cmdline":"cat /inputs/report.json","result_mode":"file"}` to the existing `POST /execute`.
The response includes a preview of the first 256 output bytes (rendered as text) and
`result.path`, `result.content_type`, and `result.bytes`. Each successful call publishes its own
complete stdout file, up to 8 MiB. Redirected commands save their ordinary stdout, which is empty.
File publication failure is reported after execution, so replaying a side-effecting command can repeat
its effect. Inline execution keeps its previous response. File mode accepts the host workspace identity only.

Use `ls /_tools_results`, `cat <result.path>` or `page <result.path> <offset> <limit>` through
`/execute`. For binary output use authenticated `GET /results/<filename>?offset=0&limit=65536`
and advance by the number of bytes returned. An empty page marks EOF. The shell result mount is read-only.
JSON, text and binary output retain their original bytes. This implements the preview, independent result
files and later reading behavior of [Strands Stash](https://github.com/strands-agents/stash/blob/d2de98fba4345284281092560f797ddce5f58e86/crates/stash-backend/src/tool_result.rs)
for AgentVFS command output. The comparison covers stdout. Stash also projects individual MCP content blocks.

With fixed mounts, a host can pass `--allow-command cat --allow-command grep --allow-command wc`.
Every stage must have a grant before the first stage runs. In this mode redirects are denied;
a grant for a mutating command such as `cp` explicitly permits its normal writes to writable mounts.
With no command flags, existing command behavior is preserved. This gate applies to the AgentVFS
interpreter. The shell accepts adjacent pipe and redirect operators and treats quoted operators as text.
