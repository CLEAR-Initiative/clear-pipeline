---
status: staging
date: 2026-12-28
---

# A ReliefWeb event carries its section's figure crops as `signalInput.media`

`reliefweb_gx` crops a report's figures before the router fork and stores them in
S3. The event branch held the crops on the intake record and then dropped them,
so an event showed no image. This change lets those crops reach the event.

Each `reliefweb_gx` signal now carries the S3 keys of its figure crops in
`signalInput.media`. clear-api already stores `media` (`signals.media`) and
presigns it on read (`Signal.media`), the same path a manually submitted signal's
media uses, so a client gets a URL it can show. No clear-api change is needed
([Exponential #1979](https://www.exponential.im/w/clear/products/clear/tickets/1979)).

The event carries the image only. The figure's vision transcription and
retrieval tags, which `report_figures` already holds for the context branch, are
not surfaced on the event.

## Figures attach at section level, not report level

A ReliefWeb report's occurrence data comes from one section of the report, so a
report-level set of figures would put infographics from unrelated sections on
every event. A signal therefore carries only the crops whose page falls inside
its own occurrence section.

This rule already exists at the absorber and needs no new join. `attach_images`
(`providers/document.py`) gives each segment the crops whose `page` is inside the
segment's page range, and `document_absorber.py` builds the segments with
`segments_for(..., images=all_images)`. So `record.images` for an occurrence
segment is already that section's crops. The change only lets those keys through
to `media`.

Consequences, all intended:

- A figure on a page that no occurrence section covers reaches no signal.
- A figure on a page that two adjacent occurrence sections share reaches both
  signals. Each reference is correct; clear-api dedupes nothing, but each crop is
  one real reference on each event.
- The keys are deduped by S3 key and capped at `MAX_MEDIA_PER_SIGNAL` (a low
  guard; one section holds few figures).

## The envelope still stays out of `signalInput`

`media` is a separate top-level field: a list of S3 key strings only. It is not
the envelope. The envelope — the chunks and the full image refs — still travels
in its own column and is still stripped before the event push, and `rawData`
stays a compact descriptor. So the reason in
[`document-envelope-stays-out-of-signal-input`](document-envelope-stays-out-of-signal-input.md)
holds: no chunk text and no image payloads reach clear-api. Only the lightweight
S3 keys do, on purpose.

## `media` is written when the signal is created, not revised

`CreateSignalInput` carries `media`; `UpdateSignalContentInput` does not. A
report's figures do not change between re-ingests, so `media` is set once, when
the signal is created. A re-ingest of an unchanged report is a get-or-create
no-op, so it adds no duplicate. A re-ingest whose content changed takes the
update path, which has no `media` field, so the created `media` stays.

## The pipeline deploys before clear-api has `media`

clear-api's `CreateSignalInput.media` is on dev, not prod. If the pipeline sends
`media` to a clear-api that does not define it, graphql-js refuses the whole
mutation and every `reliefweb_gx` create fails. So `create_signal` drops `media`
and retries without it when clear-api rejects the field, and skips it until the
process restarts. This mirrors the same fallback for `countryLocationId` (#2236)
and `relevance` (#1612), and lets the pipeline deploy in either order.

## Correction: `router_context._report_id` returns the bare native id

`router_context._report_id` returns the **bare** native report id (`rw-1`) for a
document segment. It strips both the `#s<i>` suffix and the `<source>:` prefix.
This matches the legacy weekly path and the gx figure-key prefix
([`reliefweb-gx-figure-keys-have-no-country`](reliefweb-gx-figure-keys-have-no-country.md)),
so the gx upsert replaces the weekly path's rows instead of duplicating them.

`figure_capture.py`'s module docstring states the opposite — that the key is the
"source-qualified `report_id`" and reads `router_context._report_id → reliefweb:rw-1`,
"not the legacy weekly path's bare numeric id". That is wrong. The docstring is
left unedited because this repo's comment check refuses a changed docstring line;
this ADR is the correction of record.
