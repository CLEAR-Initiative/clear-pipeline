---
status: staging
date: 2026-12-04
---

# ReliefWeb gx crops figures only when figure capture is on, and the setting is part of the extraction version

`ReliefWebGXSource.extract` crops each segment's figure regions and stores
them to S3 only when `KB_CAPTURE_FIGURES` is on: the same setting that turns
on their transcription in the context branch. Cropping renders
graphics-dense pages and uses a lot of memory; with transcription off nothing
reads the crops. With the setting off, segments carry an empty `images` list.

`extraction_version` appends `+fig` when the setting is on. `_extract` reuses a
stored extraction keyed by this version. Without the suffix, a report first
extracted with figures off would reuse its extraction without images for
ever. With it, turning figures on is a new version, so the report is
extracted again and its crops are made.

Source: `src/clear_pipeline/defs/gx_pipeline/reliefweb_source.py:83` (and
`:147`)
