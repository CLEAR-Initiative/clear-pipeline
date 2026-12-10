## What

## Why

## Merge Danger

<!-- What could break when this merges or ships, and for whom. "None" is fine. -->

## Manual deploy steps

<!--
Required: CI fails the PR while this section is blank.

Write "None" if nothing has to be done by hand when this ships.

Otherwise list every step the code needs but no code performs (insert a row,
set a secret, run a script). For each step give the exact command, then one
checkbox per environment, and link the ticket that tracks the prod step. You
own each step until prod is ticked. Example:

```bash
<exact command>
```
- [ ] dev
- [ ] prod: https://www.exponential.im/w/clear/products/clear/tickets/<number>

Better still, make it code: a row that code looks up by name ships as a
migration, never only in clear-api seed.ts.

A data source's verify steps do NOT go here. They can only run once the code
is in the environment, and this section gates the `dev` -> `prod` sync, so a
step listed here would block the release that makes it possible. Use the
Post-deploy verification section below.
-->

## Post-deploy verification

<!--
Only for a PR that adds, removes or rewrites a data source. Delete this
section otherwise.

These checks run AFTER the code is in the environment, so they cannot gate the
merge that ships it: a new source finishes no run and appears on no detection
page until its image is built, and the prod image is built by the `dev` ->
`prod` sync merge. That is why they sit outside "Manual deploy steps", which
`sync-pr-body.yml` turns into prod checkboxes that hold the sync at a
"changes requested" review until they are ticked.

Nothing in CI gates these. The source's ticket does: it stays in QA until all
three pass on prod (Release Standards, section 6.2).

1. After one full run, count the source's signals by status: none FAILED.
2. Open three signals: each has a location, a severity and an event.
3. Detection page, Signals tab, filter by the source: the signals show.

- [ ] dev
- [ ] prod: https://www.exponential.im/w/clear/products/clear/tickets/<number>
-->
