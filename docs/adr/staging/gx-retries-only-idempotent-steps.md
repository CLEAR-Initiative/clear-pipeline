---
status: staging
date: 2026-12-04
---

# gx retries only the steps that are safe to re-run

Reading Iceberg table metadata fails now and then on a transient S3 fault: a
timeout, or a 403 the S3 gateway sometimes returns for a valid request. The S3
retry in `providers/s3.py` wraps the boto3 client only; Iceberg reads through
the pyarrow S3 client, which that retry does not cover.

So the gx steps that read Iceberg carry `GX_RETRY_POLICY` (two retries,
exponential backoff from 30 s). It goes only on steps that are safe to re-run:

- bronze re-polls the same window, because its watermark holds until the step
  succeeds;
- reconcile and gold upsert keyed on `externalId`;
- temporal and match only read.

Push never gets it: it writes to clear-api, and a blind re-run could repeat a
write.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py:86`
