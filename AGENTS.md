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

### Data sources

Before you add, remove or rewrite a data source, read "Adding a signal source" in `CONTRIBUTING.md`. A source is complete only when one real record reaches the detection page with a location, a severity and an event: the six conditions are in the [Release Standards, §6.2](https://www.exponential.im/w/clear/pages/cmvrxypy90005js08dekmnuzf). Green tests do not show a missing connector or a missing severity.

### Git flow

`dev` → `prod`. Branch from `dev` and PR into `dev`; "Sync prod with dev" PRs ship `dev` to `prod`, which is production and the deploy trigger: a Ticket is `DONE` only once its commit is on `prod`. `master` is legacy; do not target it. See `docs/agents/git-flow.md`.

### Dagster logs

Run logs for both environments are readable from the CLI with `scripts/dagster-logs` — the Dagster GraphQL event log, the same records the UI run page shows. Prefer it over asking a human to paste an excerpt: `scripts/dagster-logs runs -e prod -j translate_job -s FAILURE` to find a run, then `logs <run-id> -l WARNING` to read it. Needs one `~/.netrc` line per environment, and the password there is the plaintext, not the bcrypt hash in Vaultwarden. See `docs/agents/dagster-logs.md`.

### Repo skills

Skills that belong to this repo live as real directories in `.claude/skills/`, next to the symlinks of the installed ones:

- `add-ruff-rule-set`: add one Ruff rule set to the lint in its own PR, with its fixes and no new `# noqa`. The open sets and their counts are in ticket 1857.

### Installed skills

Configured via `/setup-matt-pocock-skills` on 2026-07-15. All are symlinked into `~/.claude/skills`, so they're available in every repo on this machine — not just this one.

Source of truth is [`exponential-im/skills`](https://github.com/exponential-im/skills) (MIT), installed into `.agents/skills/` via `skills.sh` and pinned in `skills-lock.json`:

| | |
|---|---|
| Ticket lifecycle | `setup-git-flow`, `start-ticket`, `ship-ticket`, `setup-merge-hook`, `to-expo`, `to-prd` |
| Review | `review`, `pr-review`, `pr-fix-all` |
| Process | `triage`, `grill-with-docs`, `setup-matt-pocock-skills` |

Add more with `npx skills@latest add exponential-im/skills@<name> -y -p` — this keeps `skills-lock.json` correct. Don't copy skill directories by hand; the lock file is how vintages stay consistent.

Two skills come from **upstream [`mattpocock/skills`](https://github.com/mattpocock/skills)** instead, vendored as real directories in `~/.claude/skills` with `PROVENANCE.md`: `domain-modeling` (byte-identical to exponential-im's) and `grilling` (exponential-im's is an older, thinner variant). Prefer exponential-im for anything new.

**Not installed**, though available from `exponential-im/skills` if wanted: `improve-codebase-architecture` (needs `codebase-design`), `diagnosing-bugs`, `tdd`, `implement`, `to-tickets`, `to-issues`, and ~28 others.

`exponential-im/skills` is a fork of Matt Pocock's set with Exponential support added — upstream has none, and has since renamed `to-prd` to `to-spec`. Expect drift if you mix the two.

### Tool skills (third-party)

| Skill | Source | Commit | Licence | Use it for |
|---|---|---|---|---|
| `dagster-expert` | [`dagster-io/skills`](https://github.com/dagster-io/skills), path `plugins/dagster/skills/dagster-expert` | `a1d89d1` | Apache-2.0 | Dagster APIs and the local `dg` CLI: assets, schedules, sensors, declarative automation, asset selection, `dg check` / `list` / `scaffold` / `launch` / `dev` |

**This repo wins.** When a third-party skill disagrees with this file, `CONTEXT.md`, an ADR in `docs/adr/` or a rule in `.claude/rules/`, follow the repo. Do not edit the files under `.agents/skills/`: that breaks the hash in `skills-lock.json`. Write the exception here instead.

House rules for `dagster-expert`:

- **Read the repo first.** The skill says to explore the project only "if strictly necessary". Ignore that: read `CONTEXT.md`, the matching ADRs and the matching `.claude/rules/` before a change, as above.
- **We run Dagster OSS, not Dagster+.** Ignore `references/cli/api/`, `references/cli/plus/`, `references/deployment/`, the Dagster Plus MCP server and `dg api`. For run logs use `scripts/dagster-logs`.
- **Every LLM call goes through `src/clear_pipeline/providers/llm.py`** (ADR 0003). Do not add `dagster-openai` or another LLM integration library, even though the skill says to always prefer one.
- **Every write goes to clear-api over GraphQL.** No database resource, Sling or `dagster-postgres` write path from an asset.
- **Keep the layout.** Connectors go in `providers/`, area code next to its asset in `defs/<area>/` (`.claude/rules/providers.md`). Do not convert existing assets or sensors to components.
- **Ask before `uv add`.** Name each new dependency and its licence in the PR body.
- **Never run `dg launch` or `dg dev` with prod settings** (`--env-file .env.prod` or a prod `.env`). That runs assets against prod clear-api and paid LLMs.
- **Never print secrets** (`--show-value`, `dg plus config view`, API tokens).
- **Broken pointers upstream.** Several references point to a "Quick Reference" in `SKILL.md` that does not exist. Use the Reference Index in `SKILL.md` instead. `components/creating-components.md` links to `../cli/list/components.md`; the file is `references/cli/list-components.md`.

The upstream licence (Apache-2.0) is in `.agents/licenses/dagster-io-skills.LICENSE`. It is kept outside the skill directory so the hash in `skills-lock.json` stays correct.

Install a tool skill by path, not by name: `npx skills@latest add dagster-io/skills@dagster-expert` installs a deprecation stub that has the same name. The command used here:

```bash
npx skills@latest add https://github.com/dagster-io/skills/tree/master/plugins/dagster/skills/dagster-expert -y -p
```

**Not installed:** `dignified-python`. Dagster Labs removed it from `dagster-io/skills` (CHANGELOG, "Removed"); it is no longer published.

### Known tooling issues

- **`exponential tickets list --branch` / `--pr` are silently broken** in CLI 1.6.0 (verified 2026-07-15). Filters are ignored, so a nonexistent branch returns the whole product's tickets instead of none, with no error. Don't build automation on them. This affects `/setup-merge-hook`, whose GitHub Action promotes tickets by looking them up from the merged PR — if the Action calls the API directly rather than via the CLI it may be unaffected, but verify before trusting it.
- `exponential --version` misreports `1.0.0` regardless of the installed version. Use `npm ls -g exponential-cli`.
