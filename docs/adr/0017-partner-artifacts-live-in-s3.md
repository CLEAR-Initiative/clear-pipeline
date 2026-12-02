---
status: accepted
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
```

Two categories, and the distinction matters. The **loaded** three are fetched by
code, so they have fixtures and the loader validates them. The **reference** two
— the indicator lists ADR-0009 cites — have never been read by any code; they
are kept so that untracking them does not lose them. They are uploaded, never
fetched, and so have no fixture and no loader path.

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

So `providers/s3.py`'s in-call retry (clear #1833) cannot clear this: it
re-issues on the same client. That also explains why the 2026-12-02 ingest
incidents only recovered when Dagster retried the whole **step** — a new
process, hence a new client.

The artifact loader therefore retries by **rebuilding the client**, one attempt
each, and does not sit through the client-level backoff first. Eight rebuilds
make a failure vanishingly unlikely; measured 25/25 cold fetches, two of which
needed a second or third build.

**The write paths still carry the ineffective retry.** Fixing
`providers/s3.py` so its retry rebuilds the client is a separate change — it
touches every S3 caller — and is tracked separately.

## Tests read a structure-only fixture

Ten test files name real node keys and the loader validates the declared counts
(22 / 97 / 576), so the suite needs the taxonomy's shape. `tests/fixtures/artifacts/`
holds every key, name and level with the **prose replaced** by placeholders, built
by `scripts/build_artifact_fixtures.py` from a real export. `tests/conftest.py`
points `CLEAR_ARTIFACTS_DIR` at it for the whole run.

So the repository keeps the taxonomy's *structure* and loses its *content*. That
split is deliberate: the slugs are already semi-public (clear-api's public test
carries `pillars_1d/casualties/injured`), while the definitions and analytical
questions are the partner's. `tests/test_artifacts.py` asserts the fixtures carry
no prose, because a careless regeneration is the one way that stops being true.

The fixture provenance block carries neutral values. The real artifacts name the
framework owner, which is fine in a private bucket and not in a public repository.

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
