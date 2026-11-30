"""Split extracted PDF text into overlapping token windows.

Chunk parameters:
  size   = 800 tokens   — large enough to preserve local context
                          (a single sitrep bullet + its rationale),
                          small enough that a chunk still fits inside
                          the LLM contextualization prompt without
                          eating the doc-level cache budget.
  overlap = 100 tokens  — enough to keep sentences that straddle a
                          boundary retrievable from either side. The
                          same paragraph may appear in two chunks;
                          that's a feature for retrieval, not a bug.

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
CHUNK_TOKENS = 800
CHUNK_OVERLAP_TOKENS = 100

def _s3_client():
    from clear_pipeline.providers.s3 import s3_client

    return s3_client()


def _chunks_key(iso3: str, report_id: str) -> str:
    return f"{chunks_prefix(iso3)}/{report_id}.jsonl"


def _read_pages(s3, bucket: str, key: str) -> list[dict]:
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    return [json.loads(line) for line in body.splitlines() if line]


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
    for report in kb_pdf_text:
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

        chunks_key = _chunks_key(iso3, report["report_id"])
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
        "reports_chunked": dg.MetadataValue.int(len(summaries)),
        "total_chunks": dg.MetadataValue.int(total_chunks),
        "chunk_size_tokens": dg.MetadataValue.int(CHUNK_TOKENS),
        "chunk_overlap_tokens": dg.MetadataValue.int(CHUNK_OVERLAP_TOKENS),
        "s3_prefix": dg.MetadataValue.text(f"s3://{bucket}/{chunks_prefix(iso3)}/"),
    })
    return summaries
