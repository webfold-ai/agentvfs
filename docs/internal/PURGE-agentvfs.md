# History purge for agentvfs (instructions for the owner)

Internal notes, not product documentation. **Nothing in this file has been applied to the remote.** The rewrite below
was run only in a local mirror clone made on 2026-11-29. Rewriting and force-pushing a remote is an owner action.
The repo-root `.harness/` files named below are not in the current tree or in the history visible in this clone.

## What the rewrite removes

Paths removed from all history: `.harness/` (agent-harness files containing `/home/<user>/` paths and agent-config paths) and `.cargo/config.toml` (comment-only file naming internal tooling).

Plus text replacements in every historical blob (`replace_common.txt`): `/home/<user>/` becomes `/home/user/`,
`/Users/<name>/` becomes `/Users/user/`, any `*twn.network` hostname becomes `internal.example`, and the literal
username `ctown` becomes `user`. Commit messages and author/committer identities are **not** rewritten (see "Not covered").

## Commands (run by the owner, in an empty directory, never in the working clone)

```sh
cat > replace_common.txt <<'EOT'
regex:/home/[a-z][a-z0-9_-]*/==>/home/user/
regex:/Users/[A-Za-z][A-Za-z0-9_-]*/==>/Users/user/
regex:[A-Za-z0-9.-]*twn\.network==>internal.example
literal:ctown==>user
EOT
git clone --mirror https://github.com/webfold-ai/agentvfs.git agentvfs.git
cd agentvfs.git
git filter-repo --force --replace-text ../replace_common.txt --invert-paths --path .harness --path .cargo/config.toml
# verify (all of these must print nothing / 0):
git log --all --name-only --format= | grep -cE '^\.harness/|^\.cargo/config\.toml$'
git rev-list --objects --all | grep -cE '^\.harness/|^\.cargo/config\.toml$'
# publish the rewritten branches and tags (this is the force-push; owner only):
git push --force --prune origin 'refs/heads/*' 'refs/tags/*'
```

`git filter-repo` removes the `origin` remote on purpose; re-add it with `git remote add origin <url>` before the push.
GitHub rejects updates to `refs/pull/*`; they are handled below.

## GitHub-side steps (cannot be done with git)

1. Old commits stay reachable on GitHub **by SHA and through `refs/pull/*`** after a force-push, and cached views can persist.
   Contact GitHub Support (private repository, sensitive-data removal request) and ask them to run garbage collection and
   purge the cached views and the pull-request refs. Give them the old SHAs listed by `git rev-list --all` in the original mirror.
2. Close or delete the pull requests whose heads still contain purged paths (their `refs/pull/N/head` refs keep the blobs reachable).
3. Alternative: publish from a **fresh repository** seeded from the rewritten mirror. That needs an owner exception to the
   no-new-repos rule and loses stars, issues and PR history.
4. Every existing clone, fork and CI cache still holds the old history; ask collaborators to re-clone.
5. Rotate nothing here: the scan found no real credential (see the audit PR). If you know of one, rotate it first.

## Verification run on the local mirror (2026-11-29)

```text
purged-path commits remaining: 0
purged-path objects remaining: 0
exposure rows before/after: 23 -> 16
after, by type:
      5 agent-harness-text;      4 home-path;      2 internal-domain;      1 personal-email;      4 private-org-link;
 <- secret-shape classes (fixtures)
```

## Residual exposure after the rewrite (path and type only; values never printed)

Rows are paths that still match a pattern after the rewrite; replaced home paths still show as `/home/user/` matches.
Personal-email and private-org-link rows are omitted here (author emails and links to non-public repositories also remain; list in the audit PR comment).

- `Cargo.toml`: agent-harness-text home-path
- `crates/agentvfs/src/resources/local_sessions.rs`: agent-harness-text
- `crates/agentvfs/src/resources/iotadb_resource.rs`: internal-domain
- `crates/agentvfs/tests/local_sessions.rs`: agent-harness-text
- `docs/local-session-wiring.md`: home-path
- `.gitignore`: agent-harness-text
- `README.md`: agent-harness-text home-path internal-domain
- `workspace.example.toml`: home-path

## Not covered by this rewrite

- Commit messages and the author/committer names and emails of every commit (a public flip exposes them).
- Internal IPs, hostnames, repository names and Operately ids that appear inside code, test fixtures or datasets
  (the rows above); changing them would change code or corrupt fixtures.
- Whatever is inside forks and clones that already exist.
