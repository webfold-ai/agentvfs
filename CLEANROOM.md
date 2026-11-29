# Provenance statement: implementation of a prior project's idea

Not legal advice. This is a record, not a warranty. Statements marked **OWNER-STATED** come from the maintainers and
were **not verified** by the audit unless a check is listed.

**Public wording:** `agentvfs` is implemented from the public documentation of the idea, in Rust, without copying
upstream source (maintainers' statement).

| Item | Detail |
|---|---|
| Prior work | **strukto-ai/mirage**, a unified virtual filesystem for agents, <https://github.com/strukto-ai/mirage>, Apache-2.0 (checked on GitHub 2026-11-29) |
| Specification / documentation the implementers read | UNVERIFIED. The source (`crates/agentvfs/src/lib.rs`, `resources.rs`) says "clean-room reimplementation of the concept" and "mirrors Mirage's `RAMResource`". Which documents or files were read is not recorded. |
| Language of the implementation | Rust. Note: the upstream repository is mostly TypeScript but also contains a Rust tree (`rust/mirage-rs`), so "different language" is not a sufficient argument here. |
| No code copied | **OWNER-STATED, UNVERIFIED** |
| Licence of upstream | Apache-2.0 (permissive; no GPL involvement) |

## Checks the audit ran (2026-11-29, upstream at depth-1 HEAD)

- **Exact-line overlap**: every line of 35 or more characters in upstream `.rs/.ts/.py/.js/.md/.toml/.yaml` files was compared with every
  such line in this repository's `.rs/.md/.toml/.yml`. Matches: 8 lines in 6 files, all generic Rust idioms
  (`use serde::{Deserialize, Serialize};`, `#[serde(rename_all = "snake_case")]`, `let mut quote: Option<char> = None;`, a
  `serde` dependency line). No distinctive code line was shared.
- **Distinctive identifiers**: public `fn/struct/enum/trait/type` names of 8+ characters: upstream 4,947, here 123, shared 8
  (`directory`, `DirEntry`, `Metadata`, `parse_path`, `register`, `response`, `snapshot`, `tokenize`), all generic names.
- Error strings, comment text and data tables were **not** compared beyond the exact-line check.

A passing overlap check shows no verbatim copy of lines; it does not show that upstream source was never read or that the
structure was not adapted. Counsel review is recommended before relying on the "clean-room" description.
