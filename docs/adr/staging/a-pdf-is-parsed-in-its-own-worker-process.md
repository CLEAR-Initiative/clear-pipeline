---
status: staging
date: 2026-12-24
---

# A PDF is parsed in its own worker process, on every path that parses one

pdfplumber builds an object model of each page. On a graphics-dense sitrep that
model is larger than the rest of the run put together. The weekly KB build hit
this in October 2026 and answered it with three rules, which `kb_pdf_text`
still follows:

1. Parse each PDF in a worker process of its own, started with `spawn` so the
   child imports `io` and pdfplumber and nothing else. A fork would carry
   Dagster, boto3 and pandas into the child.
2. Build a fresh single-worker pool per PDF. A long-lived pool stays broken
   once the OOM killer takes its worker. One bad file near the top of the
   batch took the whole week down.
3. Fall back to pypdf when pdfplumber dies. pypdf reads text without the
   per-object model. Layout fidelity drops; the report keeps its text.

The GX ReliefWeb source called `extract_pages` directly instead, so a parse
that used to kill a child process now killed the run. On 24 Dec 2026 it killed
more than that. At 07:03:36 UTC the dev `dagster-code` cgroup, capped at 4 GiB,
took both the run process (2.0 GB resident) and the `dagster api grpc` code
server. Docker restarted the container, and every other in-flight run was
reaped as "container was replaced". `reliefweb_gx` failed on all four runs
between 23 Dec 07:00 and 24 Dec 07:50.

The container has no headroom to spare. Measured the same morning: the code
server holds 698 MB, and each of the four concurrent run slots holds about
700 MB. Every run re-imports `clear_pipeline.definitions` under `spawn`. So
about 2.5 GB of the 4 GiB is committed before any work starts.

## The decision

The three rules live in `defs/knowledgebase/_pdf_isolate.py` and every path
that parses a PDF uses them: `kb_pdf_text`, `kb_manual_ingest` and the GX
ReliefWeb source. `extract_pages_resilient` is the entry point a caller wants:
an isolated parse with pypdf behind it. It raises when both parsers fail, so
the caller skips that attachment and routes the rest.

Two further rules from the same build also apply to GX:

- Figure capture stops at `KB_MAX_FIGURES_PER_REPORT`, counted across a
  report's attachments. Uncapped, a malformed PDF that flags every page renders
  every page at 150 DPI and stores each one.
- A job that parses documents carries `clear/weight: heavy`, so the run queue's
  `tag_concurrency_limits` admits one at a time.

## What this does not do

It does not make the run cheap. It bounds the damage of an expensive one: the
child dies, the parent survives, and the report keeps its text through pypdf.
Raising `dagster_code_memory_limit` would have hidden the fault rather than
bounded it, and dev would have kept the only signal that prod is unprotected.
