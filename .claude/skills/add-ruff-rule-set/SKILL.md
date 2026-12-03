---
name: add-ruff-rule-set
description: Add one Ruff rule set (UP, SIM, BLE, TRY, ASYNC, S, PT, …) to clear-pipeline's lint in its own PR, with its fixes, and no new `# noqa`. Use when a ticket asks to widen Ruff, when someone says "add the next rule set" or "turn on <set>", or when counting violations for the next sets.
---

# Add a Ruff rule set

clear-pipeline widens its Ruff rules one set per PR (`pyproject.toml`, comment above `[tool.ruff.lint]`). The first one was `B`, in [ticket 1760](https://www.exponential.im/w/clear/products/clear/tickets/1760) (PR [CLEAR-Initiative/clear-pipeline#291](https://github.com/CLEAR-Initiative/clear-pipeline/pull/291)). The open sets and their counts are in [ticket 1857](https://www.exponential.im/w/clear/products/clear/tickets/1857).

Work in the ticket loop: `/start-ticket` → this skill → `/ship-ticket`. One set per ticket, one ticket per PR.

## Rules

- **No new `# noqa` and no new `# type: ignore`.** Fix the code. If a rule is wrong for a whole area, use `[tool.ruff.lint.per-file-ignores]` with a comment that says why (for example `S101` in `tests/`).
- **Leave a rule out only on purpose.** To take a set without one rule, put the rule in `ignore` with a comment that says why. Name the choice in the PR body.
- **Use the CI version of Ruff:** `uvx ruff@0.16.9`. If `.github/workflows/check.yml` pins another version, use that one and change this file.
- **Judge each fix.** An autofix can change behaviour. Read the code around each violation before you accept a fix.
- **Out of scope:** the existing `# noqa` and `# type: ignore` comments, and the ty baseline diagnostics.

## Steps

### 1. Count

```bash
R="uvx ruff@0.16.9"
$R check src tests --select <SET> --statistics
$R check src --select <SET> --output-format concise | grep -cE ':[0-9]+:[0-9]+: '
$R check tests --select <SET> --output-format concise | grep -cE ':[0-9]+:[0-9]+: '
```

`--statistics` gives the count per rule and marks what is fixable (`[*]` safe, `[-]` unsafe). The split between `src` and `tests` tells you whether a `per-file-ignores` entry for `tests/` is the right answer.

Existing `# noqa: <rule>` comments are honoured even before the set is selected, so the count is what the set flags today.

### 2. Select the set

In `pyproject.toml`, add the set to `select` under `[tool.ruff.lint]`. Keep the comment above it current: it names each selected set and why.

### 3. Apply the safe fixes, then read the diff

```bash
uvx ruff@0.16.9 check src tests --fix
git diff
```

Read every hunk. Do not use `--unsafe-fixes` across the whole tree. To accept one unsafe fix, run it on one file and read the result.

### 4. Fix the rest by hand

For each remaining violation, read the code around it and choose the fix that keeps the behaviour. From `B` (ticket 1760):

- `B905` (`zip()` without `strict=`): `strict=True` when the iterables are built in step and a length mismatch is a bug. `strict=False` when truncation is intended, for example the shared prefix of chains of different lengths, or a helper that takes 0..n overrides. Check what happens if `strict=True` raises: is the call inside a `try` with a fallback?
- `B007` (unused loop variable): rename it to `_name`.
- `B017` (`pytest.raises(Exception)`): assert the specific exception the code raises, for example `dataclasses.FrozenInstanceError` for a frozen dataclass.

### 5. Run the checks

Run every check. Each one must exit 0. Capture the exit code; do not trust filtered output.

```bash
uvx ruff@0.16.9 check src tests
uv run --frozen python scripts/ty_baseline.py
uv run dg check defs
uv run --frozen --with pytest python -m pytest -q
```

If `.venv` is stale, `uv run --frozen --with pytest` still runs the tests.

`ty_baseline.py` fails if a fix adds a type diagnostic. Fix the code. If the set fixed diagnostics, the script says so: run it with `--update` and commit the lower baseline.

### 6. Ship

Run `/ship-ticket`. In the PR body:

- The set, its count before (from step 1), and the count after (0).
- Each rule you put in `ignore` or `per-file-ignores`, and why.
- Each fix that can change behaviour, and why it is safe. Put these in "Merge Danger".
- The four checks with their output.

Then update ticket 1857: tick the set, and correct a count if it changed.

## When a new rule set is proposed

Count it with step 1 and add a row to ticket 1857's table. Do not select it in the same PR as another set.
