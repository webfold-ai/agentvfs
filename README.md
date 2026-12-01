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
