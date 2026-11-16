# Local memory mounts: wiring, verification and limits

Task: `implement-agentvfs-mem-422GR7LwSub6bMKwsIf3B`.

The existing Claude/Codex session resources are now exported behind the opt-in
`local_sessions` feature and accepted by the real CLI. No second VFS, index or
memory store was added. Feature-enabled builds do not scan history until an
explicit mount is requested.

## Build and read

```sh
cargo build --locked -p agentvfs-cli --no-default-features --features local_sessions
cargo run --locked -p agentvfs-cli --no-default-features --features local_sessions -- \
  --mount /memory/claude=claude:/EXPLICIT/CLAUDE/PROJECTS/ROOT \
  run 'ls /memory/claude/sessions'
cargo run --locked -p agentvfs-cli --no-default-features --features local_sessions -- \
  --mount /memory/codex=codex:/EXPLICIT/CODEX/SESSIONS/ROOT \
  run 'ls /memory/codex/sessions'
```

`claude` and `codex` without a colon select their home-directory defaults;
`claude:/root` and `codex:/root` select only that explicit root. Empty explicit
roots fail rather than falling back to HOME. Tests use synthetic fixture roots
only, including a directory name with spaces and Unicode content.

Each session is a directory exposing `raw.jsonl`, `messages.jsonl`, `tool_use.jsonl`
and `thinking.jsonl`. Views remain read-only. These paths belong to the embedded
`Workspace`; they are not host filesystem/FUSE paths. In particular Webfold's host
folder walker cannot read them directly until the source-read seam is connected.

## Build portability repair

Main `87617a3` used missing absolute dependencies `/home/ctown/projects/sangdb`
and `/home/ctown/projects/transport`, so a clean checkout failed before tests.
They now use Git revisions, with the lockfile updated:

- sangdb `1d8f2a85ef20df77baf7cf40abaac3c4ea334862`;
- transport `c8a6e7822ded9a24e30ffc9deac2427eac084076`.

This removes host-path dependence, not the need for authorized dependency access.
Unrelated substrate features were not certified against these pins.

## The existing remote `mem` resource

`mem` is different from `local_sessions`: it mounts an existing mem-server's
facts/episodes through `/list` and `/get`. Its manifest declared `transport` but
implementation still referenced undeclared `reqwest::Client`, producing two
compile errors. The HTTP boundary now uses the declared native transport:

- same POST paths, JSON scope and caller bearer;
- no redirects, so credentials are not forwarded to a redirect destination;
- upstream error bodies are not included in errors, since they can contain private
  memory or credentials;
- read-only behavior preserved.

Two tests send real HTTP over loopback through the production adapter: list/get
with scope and bearer; redirect refusal/error-body suppression. Their server
responses and bearer are synthetic fixtures, not production mem-server evidence.

The native transport supports the legacy read-only mem mount; this change does
not define mem-server as the new Webfold canonical store or deploy that server.

## Measured gates on Linux

| Gate | Named baseline | Repaired branch |
|---|---|---|
| Clean main `87617a3` | Manifest loading fails before tests | Host-specific paths removed |
| Portability-only commit `b477fab`, disk library | 5 passed; local-session integration suite runs zero tests | 14 local-session library/integration tests pass |
| Local-session CLI | Mount specs absent | 3 real CLI tests pass |
| Legacy mem library build | Two unresolved `reqwest` compile errors | Builds with declared native transport |
| Combined selected-feature tests | No working combined baseline | **21 passed** (12 library + 4 local-session integration + 2 mem HTTP + 3 CLI) |
| Clippy selected disk baseline | 1 error: unknown `local_sessions` cfg | **0 errors/warnings** for combined selected-feature workspace/all-targets gate |

Commands:

```sh
cargo test --locked --workspace --no-default-features --features disk,local_sessions,mem
cargo clippy --locked --workspace --all-targets --no-default-features \
  --features disk,local_sessions,mem -- -D warnings
cargo build --locked -p agentvfs --no-default-features --features mem
```

The test box has unrelated user-level Cargo patches. Final locked gates ran with
an isolated Cargo home and `--manifest-path` from `/`, avoiding inherited ancestor
configuration; dependency caches were reused, no credentials/config were copied.
The committed lockfile contains no unused guardfold/modelfold patches.

Negative controls, actually run:

1. Disable the explicit `claude:ROOT` dispatch arm →
   `explicit_claude_root_reads_and_refuses_writes` fails, exit 101. Restore → CLI
   3/3 passes.
2. Enable redirects on the mem HTTP client →
   `redirect_does_not_forward_bearer_or_expose_error_body` fails at its two-second
   bound, exit 101. Restore → remote HTTP 2/2 and combined 21/21 pass.

The Linux/macOS/Windows CI matrix is added for these exact selected features.
All three jobs on PR #2 were refused before execution by GitHub's account
payment/spending-limit block (macOS job 133191369085 has zero steps and no runner;
Windows 133191368796 and Ubuntu 133191368352 have the same billing annotation).
**Local evidence is Linux only; the failed job statuses are not compile/test failures.**

## Explicit boundaries

- No FUSE implementation, Webfold ingestion seam, Pi resource, cloud OAuth
  connector, or search index is introduced here.
- Caller authorization is not inferred from local history. Local-resource tests
  explicitly document that caller identity is ignored: the owner/host must control
  which root can be mounted. These are not multi-tenant sandbox certification.
- The regular DiskResource's read-only/caller/symlink confinement is a separate
  boundary; passing local-session symlink tests does not certify DiskResource.
- Full default/all-features builds include other legacy remote modules still
  referencing `reqwest` without declaring it. Use the selected features above;
  do not treat this as an all-features clean-build claim.
- macOS/Windows runtime validation and live mem-server authentication remain
  unverified until those gates actually run.
