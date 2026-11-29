# Attribution

What this repository draws on, and what it copied. Dependencies and their licences are in
[`THIRD-PARTY-LICENSES.md`](THIRD-PARTY-LICENSES.md); retained notices are in [`NOTICE`](NOTICE).

| # | What | Source | Licence | How it was done |
|---|------|--------|---------|-----------------|
| 1 | Concept: a unified virtual filesystem and shell for agents; the `RamResource` name and shape | [strukto-ai/mirage](https://github.com/strukto-ai/mirage) | Apache-2.0 (licence file observed on GitHub, 2026-11-29) | Implemented in this repository from the published description of the idea. The source comments (`crates/agentvfs/src/lib.rs`, `resources.rs`) say "implemented ... from the published description of the concept" and "mirrors Mirage's RAMResource". Upstream is Apache-2.0; its licence and attribution are retained in `NOTICE`. See [`CLEANROOM.md`](CLEANROOM.md). |
| 2 | `.cargo/audit.toml` | Header comment in the file: copied from another in-house project, then rewritten for this cargo-audit | In-house, same owner | Configuration only |
| 3 | Shell semantics (pipes, redirects, globs, quoting) | POSIX / bash behaviour | n/a (specification) | Implemented from the specification |

No third-party source is vendored. There are no forks. No file in the tree is a port from GPL, LGPL, AGPL or
non-OSI licensed code. Checked on 2026-11-29 by searching every tracked file for "ported from", "adapted from",
"vendored from", "based on", "derived from", "copied from" and licence names; the only hits are row 1 and row 2 above.
Every dependency in `THIRD-PARTY-LICENSES.md` is licensed under MIT, Apache-2.0, BSD, ISC, Zlib, Unicode, Unlicense
or CDLA-Permissive-2.0 terms; the two `r-efi` crates also offer MIT and Apache-2.0, which is what is used.

## Licence history

MIT, then `FSL-1.1-ALv2` (2026-09-26), then Apache-2.0 (2026-11-07 to 2026-11-12). The FSL period means a
version under a non-OSI licence exists in the project's history. The current licence is Apache-2.0.

## Owner confirmations

- The copyright holder and year for `NOTICE` are: `<<COPYRIGHT HOLDER AND YEAR - owner to confirm>>`.
- Everyone who contributed during the MIT and FSL periods agreed to the move to Apache-2.0.
- `.cargo/audit.toml` came from another in-house project of the same owner.
