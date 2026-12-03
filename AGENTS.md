# clear-pipeline

A pipeline for extracting humanitarian datapoints from ReliefWeb.

## Agent skills

### Issue tracker

Issues and PRDs live in **Exponential** (workspace `clear`, product `clear`) via the `exponential` CLI — not GitHub Issues. No default feature; attach one per ticket. External PRs are not a triage surface (private repo). Requires `exponential-cli >= 1.6.0`. See `docs/agents/issue-tracker.md`.

### Triage labels

Exponential has no triage labels — the five canonical triage roles map to `ticket.status` (`BACKLOG`, `NEEDS_REFINEMENT`, `READY_TO_PLAN`, `BLOCKED`, `ARCHIVED`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: `CONTEXT.md` (domain terms) and `docs/adr/` (decisions). Before naming anything (a variable, test, table, asset or ticket), read `CONTEXT.md`. Before changing an area, read the ADRs whose title touches it (`ls docs/adr/`). Skills that read `GLOSSARY.md` read `CONTEXT.md` here. See `docs/agents/domain.md`.

### Rules

`.claude/rules/`: before creating or editing a file, read every rule whose `paths:` matches it.

### Git flow

`dev` → `prod`. Branch from `dev` and PR into `dev`; "Sync prod with dev" PRs ship `dev` to `prod`, which is production and the deploy trigger: a Ticket is `DONE` only once its commit is on `prod`. `master` is legacy; do not target it. See `docs/agents/git-flow.md`.

### Dagster logs

Run logs for both environments are readable from the CLI with `scripts/dagster-logs` — the Dagster GraphQL event log, the same records the UI run page shows. Prefer it over asking a human to paste an excerpt: `scripts/dagster-logs runs -e prod -j translate_job -s FAILURE` to find a run, then `logs <run-id> -l WARNING` to read it. Needs one `~/.netrc` line per environment, and the password there is the plaintext, not the bcrypt hash in Vaultwarden. See `docs/agents/dagster-logs.md`.

### Repo skills

Skills that belong to this repo live as real directories in `.claude/skills/`, next to the symlinks of the installed ones:

- `add-ruff-rule-set`: add one Ruff rule set to the lint in its own PR, with its fixes and no new `# noqa`. The open sets and their counts are in ticket 1857.

### Installed skills

Configured via `/setup-matt-pocock-skills` on 2026-07-15. All are symlinked into `~/.claude/skills`, so they're available in every repo on this machine — not just this one.

Source of truth is [`positonic/skills`](https://github.com/positonic/skills) (MIT), installed into `.agents/skills/` via `skills.sh` and pinned in `skills-lock.json`:

| | |
|---|---|
| Ticket lifecycle | `setup-git-flow`, `start-ticket`, `ship-ticket`, `setup-merge-hook`, `to-expo`, `to-prd` |
| Review | `review`, `pr-review`, `pr-fix-all` |
| Process | `triage`, `grill-with-docs`, `setup-matt-pocock-skills` |

Add more with `npx skills@latest add positonic/skills@<name> -y -p` — this keeps `skills-lock.json` correct. Don't copy skill directories by hand; the lock file is how vintages stay consistent.

Two skills come from **upstream [`mattpocock/skills`](https://github.com/mattpocock/skills)** instead, vendored as real directories in `~/.claude/skills` with `PROVENANCE.md`: `domain-modeling` (byte-identical to positonic's) and `grilling` (positonic's is an older, thinner variant). Prefer positonic for anything new.

**Not installed**, though available from `positonic/skills` if wanted: `improve-codebase-architecture` (needs `codebase-design`), `diagnosing-bugs`, `tdd`, `implement`, `to-tickets`, `to-issues`, and ~28 others.

`positonic/skills` is a fork of Matt Pocock's set with Exponential support added — upstream has none, and has since renamed `to-prd` to `to-spec`. Expect drift if you mix the two.

### Known tooling issues

- **`exponential tickets list --branch` / `--pr` are silently broken** in CLI 1.6.0 (verified 2026-07-15). Filters are ignored, so a nonexistent branch returns the whole product's tickets instead of none, with no error. Don't build automation on them. This affects `/setup-merge-hook`, whose GitHub Action promotes tickets by looking them up from the merged PR — if the Action calls the API directly rather than via the CLI it may be unaffected, but verify before trusting it.
- `exponential --version` misreports `1.0.0` regardless of the installed version. Use `npm ls -g exponential-cli`.
