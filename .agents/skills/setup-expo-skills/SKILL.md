---
name: setup-expo-skills
description: Configure this repo for the engineering skills — set up its issue tracker, triage label vocabulary, and domain doc layout. Run once before first use of the other engineering skills.
disable-model-invocation: true
---

# Setup Exponential Skills

Scaffold the per-repo configuration that the engineering skills assume:

- **Issue tracker** — where issues live (GitHub by default; local markdown is also supported out of the box)
- **Triage labels** — the strings used for the five canonical triage roles
- **Domain docs** — where `CONTEXT.md` and ADRs live, and the consumer rules for reading them

This is a prompt-driven skill, not a deterministic script. Explore, present what you found, confirm with the user, then write.

## Process

### 1. Explore

Look at the current repo to understand its starting state. Read whatever exists; don't assume:

- `git remote -v` and `.git/config` — is this a GitHub repo? Which one?
- `AGENTS.md` and `CLAUDE.md` at the repo root — does either exist? Is there already an `## Agent skills` section in either?
- `CONTEXT.md` and `CONTEXT-MAP.md` at the repo root
- `docs/adr/` and any `src/*/docs/adr/` directories
- `docs/agents/` — does this skill's prior output already exist?
- `.scratch/` — sign that a local-markdown issue tracker convention is already in use
- Is the `triage` skill installed? (a `triage` skill folder alongside this one, or `triage` in your available skills.) This decides whether Section B runs at all.
- Monorepo signals — a `pnpm-workspace.yaml`, a `workspaces` field in `package.json`, or a populated `packages/*` with its own `src/`. Present only in a genuinely large multi-package repo; their absence means single-context, which is almost every repo.

### 2. Present findings and ask

Summarise what's present and what's missing. Then take the sections in order — one section, one answer, then the next.

Lead each section with the recommended answer so the user can accept it in a word. Give a one-line explainer only when the choice genuinely branches; skip the section entirely when exploration already settled it (Section B when `triage` isn't installed, the layout question in Section C when there's no monorepo).

**Section A — Issue tracker.**

> Explainer: The "issue tracker" is where issues live for this repo. Skills like `to-tickets`, `triage`, `to-prd`, and `qa` read from and write to it — they need to know whether to call `gh issue create`, write a markdown file under `.scratch/`, or follow some other workflow you describe. Pick the place you actually track work for this repo.

Default posture: these skills were designed for GitHub. If a `git remote` points at GitHub, propose that. If a `git remote` points at GitLab (`gitlab.com` or a self-hosted host), propose GitLab.

Also probe for Exponential: run `exponential auth status` (silently — non-zero exit means not installed or not authed). If authed, run `exponential workspaces list --json` and `exponential products list --json`; if either returns results, propose **Exponential** as the default instead of GitHub/GitLab.

Otherwise (or if the user prefers), offer:

- **GitHub** — issues live in the repo's GitHub Issues (uses the `gh` CLI)
- **GitLab** — issues live in the repo's GitLab Issues (uses the [`glab`](https://gitlab.com/gitlab-org/cli) CLI)
- **Exponential** — issues live in [Exponential](https://www.exponential.im) (uses the `exponential` CLI). If picked, also ask:
  - Which **workspace** (slug or CUID)? Show the list from `exponential workspaces list --json` and let the user pick.
  - Which **product** (slug or CUID)? Show the list from `exponential products list --workspace <picked> --json` and let the user pick.
  - (Optional) Does this repo's work roll up under a single **default feature**? If so, ask for the feature CUID; otherwise leave blank.
- **Local markdown** — issues live as files under `.scratch/<feature>/` in this repo (good for solo projects or repos without a remote)
- **Other** (Jira, Linear, etc.) — ask the user to describe the workflow in one paragraph; the skill will record it as freeform prose

Record the choice in `docs/agents/issue-tracker.md`. The GitHub and GitLab templates carry a "PRs as a request surface" flag, defaulted **off** — leave it off and don't raise it; a user who wants external PRs in the triage queue can flip the flag in the file later.

**Section B — Triage label vocabulary.** Skip this section entirely if the `triage` skill isn't installed (exploration told you) — an uninstalled skill needs no labels.

If it is installed, ask exactly one question:

> Do you want to keep the default triage labels? (recommended: **yes**)

The defaults are the five canonical roles, each label string equal to its name: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. On **yes**, write them as-is. Only if the user says no — usually because their tracker already uses other names (e.g. `bug:triage` for `needs-triage`) — collect the overrides so `triage` applies existing labels instead of creating duplicates.

**Section C — Domain docs.** Default to **single-context** — one `CONTEXT.md` + `docs/adr/` at the repo root. This fits almost every repo; write it without asking.

Offer **multi-context** — a root `CONTEXT-MAP.md` pointing to per-context `CONTEXT.md` files — only when exploration found monorepo signals. Then confirm which layout they want.

Then ask exactly one question:

> Does your team keep one list of agreed terms for several repos? (default: **no**)

On **yes**, ask where the file is: a path in this repo, or `<owner>/<repo>:<path>`. Check that you can read it. Then write it as a `- **Terms file**: ` line, outside the code block, in `docs/agents/domain.md`. `/ste` and its check script read that line. On **no**, write no such line: `/ste` uses `CONTEXT.md`. If `domain.md` already has the line, keep it and skip the question. Never suggest a file from another team or organisation.

**Section D — Git flow.**

> Explainer: The Ticket lifecycle skills (`/start-ticket`, `/ship-ticket`, `/setup-merge-hook`) need to know this repo's **Promotion chain** — the ordered list of branches work passes through (e.g. `develop → staging → main`) — and which branch is the **deploy trigger** (the merge that marks a Ticket `DONE`). They consume `docs/agents/git-flow.md`.

If `docs/agents/git-flow.md` already exists, skip this section (the user has already run `/setup-git-flow` or hand-written it). Otherwise, run the `/setup-git-flow` flow inline: detect the branching model from `gh repo view --json defaultBranchRef` plus `git ls-remote --heads origin`, apply the heuristics (full GitFlow if `develop` + intermediate + trunk all exist; simple if `develop` + trunk; trunk-based otherwise), confirm the chain and deploy trigger with the user, and write `docs/agents/git-flow.md` per the template in [setup-git-flow/SKILL.md](../setup-git-flow/SKILL.md).

You can alternatively just invoke `/setup-git-flow` directly if the user prefers.

### 3. Confirm and edit

Show the user a draft of:

- The `## Agent skills` block to add to whichever of `CLAUDE.md` / `AGENTS.md` is being edited (see step 4 for selection rules)
- The contents of `docs/agents/issue-tracker.md`, `docs/agents/domain.md`, and `docs/agents/triage-labels.md` (the last only when `triage` is installed)

Let them edit before writing.

### 4. Write

**Pick the file to edit:**

- If `CLAUDE.md` exists, edit it.
- Else if `AGENTS.md` exists, edit it.
- If neither exists, ask the user which one to create — don't pick for them.

Never create `AGENTS.md` when `CLAUDE.md` already exists (or vice versa) — always edit the one that's already there.

If an `## Agent skills` block already exists in the chosen file, update its contents in-place rather than appending a duplicate. Don't overwrite user edits to the surrounding sections.

The block:

```markdown
## Agent skills

### Issue tracker

[one-line summary of where issues are tracked]. See `docs/agents/issue-tracker.md`.

### Triage labels

[one-line summary of the label vocabulary]. See `docs/agents/triage-labels.md`.

### Domain docs

[one-line summary of layout — "single-context" or "multi-context"]. See `docs/agents/domain.md`.

### Git flow

[one-line summary — e.g. "trunk-based on `main`" or "GitFlow: `develop → staging → main`"]. See `docs/agents/git-flow.md`.
```

Omit the `### Git flow` subsection if you skipped Section D (i.e. `docs/agents/git-flow.md` doesn't exist and wasn't created in this run).

Include the `### Triage labels` sub-block, and write `docs/agents/triage-labels.md`, only when `triage` is installed and Section B ran. When it isn't, both are omitted.

Then write the docs files using the seed templates in this skill folder as a starting point:

- [issue-tracker-github.md](./issue-tracker-github.md) — GitHub issue tracker
- [issue-tracker-gitlab.md](./issue-tracker-gitlab.md) — GitLab issue tracker
- [issue-tracker-exponential.md](./issue-tracker-exponential.md) — Exponential issue tracker
- [issue-tracker-local.md](./issue-tracker-local.md) — local-markdown issue tracker
- [triage-labels.md](./triage-labels.md) — label mapping (only if `triage` is installed)
- [domain.md](./domain.md) — domain doc consumer rules + layout, and the terms file if the team has one

When using the Exponential preset, substitute the captured workspace, product, and (optional) default-feature values for the `<workspace-slug-or-cuid>`, `<product-slug-or-cuid>`, and `<feature-cuid>` placeholders before writing.

For "other" issue trackers, write `docs/agents/issue-tracker.md` from scratch using the user's description.

### 5. Done

Tell the user the setup is complete and which engineering skills will now read from these files. Mention they can edit `docs/agents/*.md` directly later — re-running this skill is only necessary if they want to switch issue trackers or restart from scratch.
