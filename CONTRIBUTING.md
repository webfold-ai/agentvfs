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

## Commit sign-off

For new contributions, read the [Developer Certificate of Origin 1.1](DCO) and add your own sign-off to each commit you submit. Contributions stay under the existing open-source license applicable to the files. You retain your copyright. The DCO requires no separate CLA, copyright assignment, additional patent waiver or general permission to relicense your work.

Sign only when you can certify one of clauses (a)–(c) and acknowledge clause (d). Check any employer or third-party rights that affect your authority to submit the work. Use your own contributor details with Git:

```sh
git commit -s
```

Git adds a trailer like this fictional example:

```text
Signed-off-by: Example Contributor <contributor@example.invalid>
```

For your own most recent unpublished commit, use `git commit --amend --no-edit -s`. For a shared branch or an open pull request, ask a maintainer how to correct a missing sign-off while preserving shared history. Only the contributor can certify their authority. Never add a sign-off on behalf of another person or automatically sign third-party, bot or AI-assisted work.

The trailer records this certification. Cryptographic signing, tests, review and security reporting follow the repository's existing procedures. The policy applies prospectively and leaves earlier commits and agreements intact.
