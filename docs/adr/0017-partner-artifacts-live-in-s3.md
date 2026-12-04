---
status: proposed
date: 2026-12-02
---

# Partner-derived artifacts live in S3, not in this repository

The analysis taxonomy, its output-schema registry and the situation question set
are generated from partner documents. They were committed: `taxonomy.json` alone
is ~590 KB of definitions and analytical questions, force-included into the wheel
so the deployed image could read it.

This repository is slated to go public. The partner content may not go with it
(clear-home ADR-0002, clear #1806), and a file removed in a later commit stays in
the history — which is why #1806 also rewrites history. Removing them from the
tree without giving the code somewhere else to read them would break the analysis
module, so the two happen together.

## Decision

The artifacts live under `artifacts/` in the private bucket the pipeline already
uses (`S3_BUCKET`), and `clear_pipeline.artifacts` fetches them.

```
s3://$S3_BUCKET/artifacts/taxonomy.json                        loaded
s3://$S3_BUCKET/artifacts/node_output_schemas.json             loaded
s3://$S3_BUCKET/artifacts/analysis_questions_first_level.json  loaded
s3://$S3_BUCKET/artifacts/indicators_complete.csv              reference
s3://$S3_BUCKET/artifacts/indicators_constrained.csv           reference
s3://$S3_BUCKET/artifacts/taxonomy_identity.json               sidecar
```

Three categories, and the distinctions matter.

The **loaded** three are fetched by code, so they have fixtures and the loader
validates them.

The **reference** two — the indicator lists ADR-0009 cites — have never been
read by any code; they are kept so that untracking them does not lose them.
They are uploaded, never fetched, and so have no fixture and no loader path.

The **sidecar** is read by one script and no asset: `taxonomy_identity.json`
maps a Notion page id to the node key that page last produced (clear #1855). A
node's key is derived from its path, and those keys are persisted outside the
artifact, so a label renamed in Notion silently re-keys the node and orphans its
stored analysis. Page ids survive a rename and keys do not, which makes this
file the only thing that can tell "renamed — migrate the old key" from "one node
added, one removed". It therefore has to reach the store even though nothing
loads it: `upload_artifacts.py` sends it when the export carries one, and
refuses the whole upload when it describes a different taxonomy than the
`taxonomy.json` beside it. It is not in `ARTIFACT_NAMES`, so it has no fixture
and no loader path.

The categorical axes in `defs/knowledgebase/datapoints_schemas.py` were
transcribed from the constrained list. Those stay in code: they are short
controlled-vocabulary tokens rather than the CSV's prose columns, and they are
Pydantic `Literal`s resolved at import — moving them would mean building the
extraction schemas dynamically from a fetched artifact.

Two sources, in order:

1. `CLEAR_ARTIFACTS_DIR` — a local directory. No S3, no credentials.
2. `s3://$S3_BUCKET/artifacts/<name>`, through `providers/s3.py`, so a transient
   `SignatureDoesNotMatch` is retried rather than failing a run (clear #1833).

Fetched lazily on first use and cached for the process: starting the Dagster code
server must not depend on S3 being reachable, and fifteen modules read the
taxonomy.

## Why S3 and not Notion, Exponential, or a private repo

The bucket is already provisioned, credentialed in every environment, and
plumbed. Measured alternatives:

| option | why not |
|---|---|
| Notion | 535 KB minified exceeds the 500 KB per-request cap; ~200 KB per code block; 15 definitions exceed the 2000-char property limit |
| Exponential | a ticket tracker: no bulk retrieval API, and it would put the tracker on the critical path of every analysis run |
| a private sibling repo | another deploy key and submodule to keep in step, for data that is not code |

Notion remains a reasonable home for the **human-editable** copy. If that
happens, it is the editorial source and a job syncs it to S3; the runtime still
reads S3.

## The retry axis is the client, not the call

Fetching from the real store exposed something the stubbed tests could not. The
RGW behind `S3_ENDPOINT` rejects a fraction of **freshly built clients** with
`SignatureDoesNotMatch`, and the condition is **sticky**: a client that fails
goes on failing, while one built moments later succeeds.

Measured on 2026-12-02, interleaved so both share the same time window, against
one object with one credential:

| | result |
|---|---|
| fresh client per request | 8 / 10 ok |
| one reused client | 10 / 10 ok |
| retry on a client that just failed | 0 / 4 ok, twice over |
| retry on a newly built client | 4 / 4 ok, twice over |

So the first version of `providers/s3.py`'s in-call retry (clear #1833) could
not clear this: it re-issued on the same client. That also explains why the
2026-12-02 ingest incidents only recovered when Dagster retried the whole
**step** — a new process, hence a new client.

That has since been fixed for every caller: `providers/s3.py` now rebuilds the
client between attempts (clear #1848, PR #287), and restores the request body
first — a retry that re-sent botocore's consumed `Body` wrote 0-byte objects and
reported success. So the artifact loader no longer carries a rebuild loop of its
own; it asks `s3_client` for a wider budget (eight attempts rather than the
per-record three, because one failure here fails a whole analysis run) and lets
the shared wrapper do the rebuilding. One mechanism, in one place.

## Tests read a minimal fixture, not the whole taxonomy

Eleven test files name real node keys and the loader validates the declared
counts, so the suite needs *some* of the taxonomy's shape. It does not need
much. The keep-set was found by rebuilding the fixture and running the whole
suite, not by reading the tests — **41 of 695 nodes**:

| keep-set | nodes | `taxonomy.json` | `node_output_schemas.json` | failing tests |
|---|---|---|---|---|
| the whole hierarchy (as first pushed) | 695 | 232,377 | 99,699 | 0 |
| every L1 and L2, one L1 branch's L3 | 137 | 39,282 | 16,427 | 0 |
| **every L1, Context's L2, one L2's L3** | **41** | **11,228** | **5,146** | **0** |
| the same without the L3 | 35 | 9,341 | 4,384 | 3 |
| only the 22 nodes a test names | 22 | 5,919 | 2,609 | 8 |

Each level is kept for its own reason, and dropping any of them was measured:

- **Every L1 (22).** `analysis_questions_first_level.json` has one row per L1,
  and the tests name 18 of the 22 by name. Keeping only those 18 fails two
  tests.
- **One L1's L2 children in full (`Pillars 1D | Context`, 9).** Three tests
  assert that this L1 has exactly nine domains, so that branch cannot be
  thinned to the nodes tests name. Plus the three L2 nodes named elsewhere, and
  one more to parent the L3 below.
- **One L2's L3 children (`Casualties | Dead`, 6).** With no L3 at all, three
  tests fail. Six is enough: the rest of that branch's 18, and the other 558,
  change nothing.

`tests/fixtures/artifacts/` holds that subset with the **prose replaced** by
placeholders, built by `scripts/build_artifact_fixtures.py` from a real export;
`node_output_schemas.json` is cut to the same nodes. `tests/conftest.py` points
`CLEAR_ARTIFACTS_DIR` at the directory for the whole run.

The remaining bytes are mostly JSON indentation: writing each node on one line
takes `taxonomy.json` to 9,012 and the registry to 4,271, a further ~19%. Not
done — it means hand-rolling the serialisation that `json.dumps` does now, and
a generated fixture is reviewed as a diff when it is regenerated.

So the repository keeps a *minimal* copy of the structure and none of the
content. Both halves of that matter:

- The **content** — definitions and analytical questions — is the partner's.
  `tests/test_artifacts.py` asserts the fixtures carry no prose and that every
  field is in an explicit allowlist, so an export that grows a new prose field
  cannot leak it by default.
- The **structure** is kept minimal because clear-home ADR-0002 permits only a
  minimal generated copy. This branch first pushed all 695 node keys and names,
  which is the whole hierarchy rather than a minimal copy.
  `test_the_taxonomy_fixture_is_a_minimal_subset_not_the_whole_hierarchy` pins
  the ceilings just above the real numbers, so widening `L2_BRANCHES` or
  `L3_BRANCHES` has to come past a failing test and be explained.

The cost is that **no unit test can assert the real taxonomy's shape.** That
claim moved to `tests/test_artifacts_s3_live.py`
(`test_the_store_holds_the_whole_taxonomy`), which checks 22 / 97 / 576 and 695
registry entries against the bucket. That is where it belongs anyway: a store
holding a truncated taxonomy would pass every unit test and then under-analyse
every country, silently. The trade is deliberate — the unit suite stays
hermetic, with no S3 credentials in CI, which also keeps it runnable on a pull
request from a fork once this repository is public.

### Even 41 names are the partner's, so this needs the owner's agreement

clear-home ADR-0002 permits a minimal generated copy in a repository that is or
will be public **only with the owner's OK**, and Zineb's for NRC material.

**Selim Fekih, the framework owner, has agreed to this repository keeping a
small portion of the taxonomy.** This ADR is written on that agreement, and the
41-node subset above is what it covers.

Two things are still outstanding, and they gate the **merge**, not the design:

- Selim's agreement recorded in writing — on
  [D-0323](https://www.exponential.im/w/clear/decisions/d/cmx4rrwg3001zl207b7dmtjbb)
  or on clear #1806. Right now it is a verbal yes relayed to the engineer.
- Zineb's OK for the NRC exposure. clear-home ADR-0002 is itself *accepted by
  James, Project Lead sign-off pending*, so this is a sign-off on the parent
  decision that this ADR cannot clear on its own.

If either answer turns out to be no, the change needed before merge is
contained: `L3_BRANCHES` and `scripts/build_artifact_fixtures.py` replace the
L1/L2 **names** with synthetic slugs, keeping the counts and the handful of keys
the tests name by hand. Nothing outside the fixture builder and the fixtures
moves, and no test that asserts behaviour changes.

So this ADR stays `proposed` until both are recorded. Accepting an ADR is a
person's decision, not an agent's.

The fixture provenance block carries neutral values. The real artifacts name the
framework owner, which is fine in a private bucket and not in a public
repository.

## Consequences

- **An environment whose bucket has no `artifacts/` prefix fails its first
  analysis run.** Upload before deploying, per environment — dev and prod use
  different buckets. `scripts/upload_artifacts.py` validates before writing:
  declared counts against actual nodes, every node's definition and question
  present, and a provenance block naming the owner and how to regenerate.
- `scripts/build_node_schemas.py` writes into an export directory and refuses to
  run against the fixtures, whose placeholder questions would classify every node
  the same way and look like a successful run.
- The wheel no longer force-includes anything but `pyproject.toml`. That
  force-include existed because its absence failed the deployed image at startup
  rather than CI; the equivalent failure now is a missing upload.
