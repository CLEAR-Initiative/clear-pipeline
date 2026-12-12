# Domain Docs

How the engineering skills should consume this repo's domain documentation when exploring the codebase.

This repo is **single-context**: one `CONTEXT.md` + `docs/adr/` at the root.

## When to read them

- **`CONTEXT.md`**: before naming anything (a variable, test, table, asset or ticket)
- **`docs/adr/`**: before changing an area, read the ADRs whose title touches it (`ls docs/adr/`)

> **Note for this repo:** `CONTEXT.md` defines the population-figure vocabulary (Affected / Casualties / PIN / Displaced) and the Report / Incident / Event Type distinction; several of those terms were actively conflated in code before it existed. `/improve-codebase-architecture` is not installed, so `/domain-modeling` is reachable via `/grill-with-docs` or directly.
>
> Note ADRs are split across two repos: extraction and modelling decisions live here; aggregation decisions live in `clear-api/docs/adr/`. ADR-0002 here and ADR-0001 there are two halves of one story.

## File structure

Single-context repo (this repo):

```
/
├── CONTEXT.md
├── docs/adr/
│   ├── 0001-....md
│   └── 0002-....md
└── src/
```

If this repo ever splits into genuinely separate domains, switch to multi-context by adding a `CONTEXT-MAP.md` at the root pointing at one `CONTEXT.md` per context, with context-scoped ADRs under `src/<context>/docs/adr/`.

## Use the glossary's vocabulary

When your output names a domain concept (in a refactor proposal, a hypothesis, a test name), use the term as defined in `CONTEXT.md`. Don't drift to synonyms the glossary explicitly avoids.

- **Terms file**: `CLEAR-Initiative/clear-home:terms/clear.md`. It holds the terms that all CLEAR repos share, their names in the code, and the words to avoid. `/ste` reads this line when it checks a ticket, a PR body or a page. The clear-home repo is private, so you need access to the CLEAR-Initiative organisation.

When `CONTEXT.md` and the terms file use different words for a shared term, use the terms file in text for people, such as a ticket title. Do not rename code for this reason. Tell the team about the difference.

If the concept you need isn't in the glossary yet, that's a signal — either you're inventing language the project doesn't use (reconsider) or there's a real gap (note it for `/domain-modeling`).

## Flag ADR conflicts

If your output contradicts an existing ADR, surface it explicitly rather than silently overriding:

> _Contradicts ADR-0007 (event-sourced orders) — but worth reopening because…_
