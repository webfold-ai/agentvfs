# Harness — Finish Claude/Codex mem resources in agentvfs, scoped to the 'agentvfs' library crate and the 'local_sessions' feature only (NOT the whole workspace, NOT agentvfs-cli, NOT the 'mem'/'s3'/'github'/'lakehouse'/'opendal' features — those are out of scope, and 'mem' is currently unbuildable workspace-wide because agentvfs-cli defaults to it and its dep:bedrock is broken upstream, a pre-existing issue unrelated to this task). Verify with: cargo build -p agentvfs --features local_sessions, cargo test -p agentvfs --features local_sessions, cargo clippy -p agentvfs --features local_sessions --all-targets -- -D warnings, cargo fmt -p agentvfs -- --check. Already done: ClaudeResource/CodexResource read-only local JSONL views verified against real ~/.claude/projects and ~/.codex/sessions files, integration tests added, README updated, all green. Ready to commit on a feature branch.

repo: /home/ctown/projects/agentvfs · phase: Planning

status: **FRESH**

## Constraints (numbered, prioritized — rank 0 is a refusal)

- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.env`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.pem`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.key`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.p12`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.pfx`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `credentials`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `secrets/`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.ssh/`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.aws/`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.gnupg/`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.git/`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.claude/`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.agents/`
- **FLOOR** (rank 0) [machine floor] Never edit/write anything whose path contains `.config/opencode`
- **C3** (rank 0) [/home/ctown/.config/opencode/AGENTS.md] A class of solution that failed once is never re-proposed; three failed
- **C4** (rank 0) [/home/ctown/.config/opencode/AGENTS.md] Never run the heavy path when the cheap path answers the question.
- **C5** (rank 0) [/home/ctown/.config/opencode/AGENTS.md] 5. Secrets are never read, written, or committed
- **C6** (rank 0) [/home/ctown/.claude/CLAUDE.md] step that is red means **REPLAN** — never retry blind, never continue
- **C7** (rank 0) [/home/ctown/.claude/CLAUDE.md] Secrets are never read, written, or committed (`.env*`, keys, credentials,
- **C8** (rank 0) [/home/ctown/.claude/CLAUDE.md] Destructive commands are never run (sudo, shutdown, mkfs, dd, force-push,
- **C9** (rank 0) [/home/ctown/.claude/CLAUDE.md] The anti-loop rule: a class of solution that failed once is never
- **C1** (rank 2) [/home/ctown/.config/opencode/AGENTS.md] If a guard ever passes something it should refuse, fix the guard — do not
- **C2** (rank 2) [/home/ctown/.config/opencode/AGENTS.md] the work. Do not substitute a generic plan, a different checkout, or a

## Verification steps

- **V1** [advisory] rustfmt clean — `cargo fmt --all -- --check`
- **V2** [advisory] clippy clean — `cargo clippy --all-targets -- -D warnings`
- **V3** [blocking] tests pass — `cargo test --quiet`
