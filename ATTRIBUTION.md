# Attribution of priors and lifted code

Not legal advice. Findings about lifted or adapted code need review by counsel before publication.
Anything not verified is marked **UNVERIFIED**. This file was produced by a repository audit on
2026-11-29; it records what the source and git history say, not what the authors intended.

| # | What | Source | Licence | How much was read or copied | Permission |
|---|------|--------|---------|-----------------------------|------------|
| 1 | Concept: a unified virtual filesystem and shell for agents; the `RamResource` name/shape | [strukto-ai/mirage](https://github.com/strukto-ai/mirage) | Apache-2.0 (checked on GitHub 2026-11-29) | Source comments (`crates/agentvfs/src/lib.rs`, `resources.rs`) say "clean-room reimplementation of the concept" and "mirrors Mirage's RAMResource". Reimplemented from the idea; no verbatim copy was found by search. How much of Mirage's source was read is **UNVERIFIED**. | Not needed for an idea under Apache-2.0; if code was read and adapted, Apache-2.0 section 4 (notice retention) applies. **UNVERIFIED**: owner to confirm no code was adapted. |
| 2 | `.cargo/audit.toml` | Stated in the file's header comment to have been "copied from another project" and then rewritten | **UNVERIFIED** (project not named) | Configuration only | **UNVERIFIED** |
| 3 | Shell semantics (pipes, redirects, globs, quoting) | POSIX / bash behaviour | n/a (specification, not code) | Reimplemented | n/a |

Algorithms and papers: none are cited in the source. Dependencies are listed with their licences in
[`THIRD-PARTY-LICENSES.md`](THIRD-PARTY-LICENSES.md).

Vendored directories: none. Forks: none.
