# Provenance: implementation of a prior project's idea

`agentvfs` implements the idea of [strukto-ai/mirage](https://github.com/strukto-ai/mirage) (Apache-2.0) in Rust.
It was implemented in this repository from the published description of that idea. No upstream source is
included. Upstream's licence and attribution are retained in `NOTICE`.

## Overlap check (2026-11-29, upstream at depth-1 HEAD)

- **Exact lines**: every line of 35 or more characters in upstream `.rs/.ts/.py/.js/.md/.toml/.yaml` files was
  compared with every such line in this repository's `.rs/.md/.toml/.yml`. Matches: 8 lines in 6 files, all
  generic Rust idioms (`use serde::{Deserialize, Serialize};`, `#[serde(rename_all = "snake_case")]`,
  `let mut quote: Option<char> = None;`, a `serde` dependency line).
- **Identifiers**: public `fn/struct/enum/trait/type` names of 8+ characters: upstream 4,947, here 123, shared 8
  (`directory`, `DirEntry`, `Metadata`, `parse_path`, `register`, `response`, `snapshot`, `tokenize`), all generic.
