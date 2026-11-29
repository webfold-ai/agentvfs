# Contributing

`agentvfs` is a preview build and a research codebase. Contributions are welcome but there is no
stability guarantee and review may be slow.

- Open an issue before a large change so we can say early whether it fits.
- Keep changes small and focused; one logical change per pull request.
- Run `cargo fmt`, `cargo clippy --workspace --all-targets` and `cargo test --workspace` before opening a pull request.
- By submitting a contribution you agree that it is licensed under the repository's licence
  (Apache-2.0), as stated in section 5 of the Apache License 2.0.
- Do not include secrets, credentials, private hostnames or personal data in commits, issues or test fixtures.
- Report security problems privately; see `SECURITY.md`.

## Agent harness

This repository carries no `.harness/` files. Agents working here use the keyed per-task harness:
`telos-harness` (from `telos`) generates one per task id and repository, stores it outside the repository,
and is federated by `conduit` and installed by `webfold-wizard`. Run `telos-hook harness generate "<task>"
--task-id <id>` before editing and `telos-hook harness verify` after each step.
