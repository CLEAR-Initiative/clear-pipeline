# Coding standards

## No comments, no docstrings

Python code in this repo has no `#` comments and no docstrings. Names, types
and tests say what the code does. Comments go stale, and a comment that
explains a shortcut lets the shortcut stay and get copied.

Allowed: tool pragmas only, with nothing after them: `# noqa: BLE001`,
`# type: ignore[…]`, `# pyright: ignore[…]`, `# pragma: no cover`,
`# fmt: off|on|skip`, a coding line and a shebang.

Where the text goes instead:

| You want to write… | Put it in |
|---|---|
| Why the code is this way (a non-obvious decision, a hidden constraint) | An ADR in `docs/adr/` |
| That a shortcut needs fixing | A ticket in Exponential |
| Text the program reads at runtime | An explicit argument, not a docstring (below) |

Some docstrings are data. Dagster uses an asset's, op's or asset check's
docstring as its description when `description=` is not passed. Pydantic puts a
model's docstring in `model_json_schema()`, and `providers/llm.py` sends that
schema, and `schema.__doc__`, to the LLM. Move such text into the explicit
argument, and check that the description or schema is unchanged.

### The check

`scripts/check_comments.py` counts comments and docstrings per file and
compares them with `scripts/comment_baseline.json`. CI fails when a file has
more than its baseline, or fewer without the baseline being lowered:

```bash
uv run python scripts/check_comments.py           # check
uv run python scripts/check_comments.py --update  # lock in a lower count
uv run python scripts/check_comments.py --strip <file.py>…  # delete them all
```

A cleaned folder's comments that still carried information are staged in
`docs/adr/from-wiped-comments/` until a person turns them into ADRs or tickets.
