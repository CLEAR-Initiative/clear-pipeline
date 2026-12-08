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

If this PR adds, removes or rewrites a data source, also list the verify steps
(Release Standards, section 6.2), each with a dev and a prod checkbox:

1. After one full run, count the source's signals by status: none FAILED.
2. Open three signals: each has a location, a severity and an event.
3. Detection page, Signals tab, filter by the source: the signals show.
-->
