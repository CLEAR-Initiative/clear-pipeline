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
server holds 698 MB, and the four concurrent run slots hold 777, 760, 657 and
339 MB. Every run re-imports `clear_pipeline.definitions` under `spawn`, which
is most of a run slot's floor. So about 3.2 GB of the 4 GiB is committed before
any work starts. The run sizes were not matched to their jobs, so it is not
known whether one of them was the ReliefWeb run itself.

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
- A job that parses documents carries `clear/weight: heavy`. The run queue's
  `tag_concurrency_limits` admits one *tagged* run at a time, and an untagged
  job is not held. Three jobs carry the tag. `reliefweb_gx` runs daily at 07:00 UTC.
  `analysis_job` runs on Wednesday at 06:00 UTC. The legacy weekly ReliefWeb
  build runs on Tuesday at 06:00 UTC, capped at six hours. So on a Tuesday or a
  Wednesday the 07:00 ReliefWeb run can wait for the job that started at 06:00.

The crop is the other half of the cost, and it is the larger half. `crop_figures`
reads and renders in the run process, not in the worker, so the parse boundary
does not cover it. On a synthetic PDF of 30 pages with 8,000 vector lines per
page, the parse adds 38 MB and the crop adds 992 MB. The figure cap does not
bound this. `crop_figures` tests each page for text *before* it tests the cap, so
every page past the cap is still parsed in full. A cap of 1 still costs 785 MB. pdfplumber also holds each page's object model until the document
closes, where `extract_pages` calls `page.flush_cache()` per page.

So `crop_pdf_bytes` closes each page once the crop has finished with it. The
crop then costs about 100 MB, and that cost no longer grows with the page count.
10 pages and 30 pages both measure about 100 MB, against 375 MB and 992 MB
before. This is why the crop does not need a worker process of its own.

## What this does not do

It does not make the run cheap. It bounds the damage of an expensive one: the
child dies, the parent survives, and the report keeps its text through pypdf.
Raising `dagster_code_memory_limit` would have hidden the fault rather than
bounded it, and dev would have kept the only signal that prod is unprotected.

It does not cover every path. `kb_manual_ingest` parses in a worker with pypdf
behind it, as the other two paths do. The legacy `kb_figures` asset still holds
every page, because it runs weekly in a run of its own and is due for
retirement. Neither the real dev reports nor the step that used the memory on
dev were measured; the numbers above come from a synthetic PDF.
