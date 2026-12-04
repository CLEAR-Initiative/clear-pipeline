"""Split extracted PDF text into overlapping token windows.

Chunk parameters:
  size   = 140 tokens   — about 4-6 sentences, so retrieved evidence
                          stays short and does not overload the
                          generation prompt.
  overlap = 40 tokens   — about 1-2 sentences, so a sentence that
                          straddles a boundary stays retrievable from
                          either side.

Both are token windows, so the sentence counts are approximate and a
chunk can start or end mid-sentence.

We tokenise with ``cl100k_base`` (tiktoken) because it's a stable,
provider-agnostic proxy. Actual per-model token counts differ (Voyage
uses a SentencePiece variant, Claude uses its own) but the *relative*
chunk lengths are what matters for the retrieval quality curve; using
one tokenizer everywhere keeps chunk boundaries reproducible even when
we swap providers.

Page-range preservation: every chunk carries the min/max page number
of the source text it covers, so a retrieval hit can cite "report X,
pages 4–5" back to the user.

S3 layout:
    reliefweb/kb/chunks/<iso3>/<format-slug>/<report_id>.jsonl

Each line is::

    {"report_id": str, "chunk_index": int, "page_start": int,
     "page_end": int, "text": str}
"""

import json
import os
from pathlib import Path

import dagster as dg
from dagster import AssetExecutionContext
from dotenv import load_dotenv

from clear_pipeline.defs.reliefweb_partitions import (
    chunks_prefix,
    country_partitions,
)

# The chunker now lives in the source-neutral document primitives
# (``providers.document``); re-exported here under its historical names so the
# existing importers (``kb_chunks``, ``router_context``, ``manual_ingest``,
# ``evals.runner``) and their tests are unaffected.
from clear_pipeline.providers.document import _encoding as _encoding
from clear_pipeline.providers.document import chunk_pages as _slice_into_chunks

load_dotenv(dotenv_path=Path(__file__).resolve().parents[4] / ".env")

# Country scope is a Dagster partition (see reliefweb_partitions); this stage's
# S3 layout is `chunks_prefix(iso3)`.
CHUNK_TOKENS = 140
CHUNK_OVERLAP_TOKENS = 40

def _s3_client():
    from clear_pipeline.providers.s3 import s3_client

    return s3_client()


def _chunks_key(iso3: str, report_id: str) -> str:
    return f"{chunks_prefix(iso3)}/{report_id}.jsonl"


def _read_pages(s3, bucket: str, key: str) -> list[dict]:
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    return [json.loads(line) for line in body.splitlines() if line]


def _existing_chunk_count(s3, bucket: str, key: str) -> int | None:
    """Line count of a report's already-written chunk JSONL, or None if it has
    not been chunked yet (or cannot be read).

    A read failure returns None so we fall back to chunking rather than
    dropping the report, matching `_existing_page_count` in `pdf_text` and
    `_existing_enriched_count` in `enrich`.
    """
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001 — not chunked / unreadable → chunk it
        return None
    count = sum(1 for line in body.splitlines() if line.strip())
    return count or None


@dg.asset(group_name="kb", partitions_def=country_partitions)
def kb_chunks(
    context: AssetExecutionContext,
    kb_pdf_text: list[dict],
) -> list[dict]:
    """Per-report chunk stream as JSONL in S3.

    Downstream (``kb_enriched_chunks``) reads back from
    S3 so chunk boundaries can be re-tweaked and the enrichment
    replayed without re-extracting PDFs.
    """
    iso3 = context.partition_key
    bucket = os.environ["S3_BUCKET"]
    s3 = _s3_client()

    summaries: list[dict] = []
    total_chunks = 0
    reused = 0
    for report in kb_pdf_text:
        chunks_key = _chunks_key(iso3, report["report_id"])

        # A report already chunked by a prior run keeps the windows it was
        # ingested with. `kb_pdf_text` reuses an extracted report but still
        # passes it on, so without this every run re-chunks the whole staged
        # back-catalogue — and after a change to CHUNK_TOKENS it would rewrite
        # those files with windows that no longer match the enriched rows
        # beside them, which `kb_upsert` reads.
        #
        # Deliberate: new settings apply to new reports. Re-chunking an old one
        # means re-paying for an LLM call per chunk across the whole archive, at
        # ~6x more chunks than before, to change evidence that is already indexed
        # and working. If a reindex is ever wanted it should be an explicit,
        # costed job — not a silent side effect of editing a constant.
        cached = _existing_chunk_count(s3, bucket, chunks_key)
        if cached is not None:
            summaries.append({**report, "s3_chunks_key": chunks_key, "num_chunks": cached})
            reused += 1
            context.log.info(
                "report %s already chunked (%d chunks) — reusing s3://%s/%s",
                report["report_id"], cached, bucket, chunks_key,
            )
            continue

        pages = _read_pages(s3, bucket, report["s3_text_key"])
        chunks = _slice_into_chunks(
            pages,
            chunk_tokens=CHUNK_TOKENS,
            overlap_tokens=CHUNK_OVERLAP_TOKENS,
        )
        if not chunks:
            context.log.warning(
                "no chunks produced for report %s", report["report_id"],
            )
            continue

        body = b"\n".join(
            json.dumps(
                {"report_id": report["report_id"], **c},
                separators=(",", ":"),
                ensure_ascii=False,
            ).encode("utf-8")
            for c in chunks
        ) + b"\n"
        s3.put_object(
            Bucket=bucket, Key=chunks_key, Body=body,
            ContentType="application/x-ndjson",
        )

        total_chunks += len(chunks)
        summaries.append({**report, "s3_chunks_key": chunks_key, "num_chunks": len(chunks)})
        context.log.info(
            "chunked report %s into %d chunks → s3://%s/%s",
            report["report_id"], len(chunks), bucket, chunks_key,
        )

    context.add_output_metadata({
        "reports_chunked": dg.MetadataValue.int(len(summaries) - reused),
        "reports_reused": dg.MetadataValue.int(reused),
        "total_chunks": dg.MetadataValue.int(total_chunks),
        # The settings NEW reports were chunked with. A reused report keeps
        # whatever it was ingested with, so this is not a claim about the whole
        # store.
        "chunk_size_tokens": dg.MetadataValue.int(CHUNK_TOKENS),
        "chunk_overlap_tokens": dg.MetadataValue.int(CHUNK_OVERLAP_TOKENS),
        "s3_prefix": dg.MetadataValue.text(f"s3://{bucket}/{chunks_prefix(iso3)}/"),
    })
    return summaries
