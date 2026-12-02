"""Document absorber (C-1661 slice 1): KbRawDocument report → sectioned
IntakeRecords. All I/O (read_pdf / extract_pages / crop_pdf / chunker / classify)
is injected, so these assert the orchestration — multi-attachment concatenation
under one page offset, figure↔page alignment, fan-out, neither-dropping, error
isolation, grouping — without S3, pdfplumber or an LLM."""

from clear_pipeline.providers import document_absorber as da
from clear_pipeline.providers.document import ImageRef
from clear_pipeline.providers.kb_sources import KbRawDocument
from clear_pipeline.providers.router import RoutingDecision


def _doc(report_id: str, s3_key: str, *, title="A report", published="2026-11-01T00:00:00Z",
         source="reliefweb", url="http://x/r") -> KbRawDocument:
    return KbRawDocument(
        source=source, report_id=report_id, pdf_s3_key=s3_key,
        title=title, published_at=published, source_url=url,
    )


def _label(text: str) -> RoutingDecision:
    occ, ana = "occ" in text, "ana" in text
    return RoutingDecision(occurrence=occ, analysis=ana, decided_by="test")


def _one_chunk_per_page(pages, **_kw):
    """Deterministic chunker: each page becomes one chunk (page_start==page_end),
    so segment boundaries are controlled by the page labels, not by tiktoken."""
    return [
        {"chunk_index": i, "page_start": p["page_num"], "page_end": p["page_num"], "text": p["text"]}
        for i, p in enumerate(pages)
    ]


def _seams(pages_by_key: dict, imgs_by_key: dict | None = None, *, unreadable=(), unparseable=()):
    imgs_by_key = imgs_by_key or {}

    def read_pdf(key: str) -> bytes:
        if key in unreadable:
            raise OSError(f"cannot read {key}")
        return key.encode()

    def extract_pages(b: bytes) -> list[dict]:
        key = b.decode()
        if key in unparseable:
            raise ValueError(f"corrupt pdf {key}")
        return list(pages_by_key[key])

    def crop_pdf(b: bytes, offset: int, seen: set):
        key = b.decode()
        out = []
        for page in imgs_by_key.get(key, []):
            h = f"{key}:{page}"
            if h in seen:
                continue
            seen.add(h)
            out.append(ImageRef(page=page + offset, s3_key=f"s3://{h}", content_hash=h,
                                 kind_hint="chart", is_full_page=False, bbox=(0.0, 0.0, 1.0, 1.0)))
        return out, len(pages_by_key[key])

    return dict(read_pdf=read_pdf, extract_pages=extract_pages, crop_pdf=crop_pdf,
                chunker=_one_chunk_per_page, classify=_label)


def test_absorb_report_fans_out_one_record_per_segment():
    pages = {"a1": [{"page_num": 1, "text": "occ incident"}, {"page_num": 2, "text": "ana trend"}]}
    recs = da.absorb_report([_doc("r1", "a1")], **_seams(pages))
    assert [(r.occurrence, r.analysis) for r in recs] == [(True, False), (False, True)]
    assert [r.segment_index for r in recs] == [0, 1]
    assert all(r.external_id == "r1" and r.source == "reliefweb" for r in recs)
    assert recs[0].lead == "occ incident" and recs[0].pre_routed
    assert recs[0].published_at == "2026-11-01T00:00:00Z" and recs[0].title == "A report"


def test_absorb_report_concatenates_attachments_under_one_page_offset():
    pages = {
        "a1": [{"page_num": 1, "text": "occ one"}, {"page_num": 2, "text": "occ two"}],
        "a2": [{"page_num": 1, "text": "ana three"}],  # physical p1 → global p3
    }
    imgs = {"a2": [1]}  # figure on a2's physical page 1 → global page 3
    recs = da.absorb_report([_doc("r1", "a1"), _doc("r1", "a2")], **_seams(pages, imgs))
    # Two segments: occurrence over global pages 1-2, analysis over page 3.
    assert [(r.occurrence, r.analysis) for r in recs] == [(True, False), (False, True)]
    assert (recs[0].chunks[0]["page_start"], recs[0].chunks[-1]["page_end"]) == (1, 2)
    assert recs[1].chunks[0]["page_start"] == 3
    # The figure's page was offset to 3, so it attaches to the analysis segment.
    assert [img.page for img in recs[1].images] == [3]
    assert recs[0].images == []


def test_absorb_report_without_crop_carries_no_images():
    pages = {"a1": [{"page_num": 1, "text": "occ"}]}
    seams = _seams(pages, {"a1": [1]})
    seams["crop_pdf"] = None  # figure capture disabled
    recs = da.absorb_report([_doc("r1", "a1")], **seams)
    assert len(recs) == 1 and recs[0].images == []


def test_absorb_report_drops_neither_segments_and_reindexes():
    pages = {"a1": [{"page_num": 1, "text": "occ"},
                    {"page_num": 2, "text": "junk"},     # neither → dropped
                    {"page_num": 3, "text": "ana"}]}
    recs = da.absorb_report([_doc("r1", "a1")], **_seams(pages))
    assert [(r.occurrence, r.analysis) for r in recs] == [(True, False), (False, True)]
    assert [r.segment_index for r in recs] == [0, 1]  # contiguous among survivors


def test_absorb_report_empty_attachments_is_empty():
    assert da.absorb_report([], **_seams({})) == []


def test_absorb_report_no_extractable_text_is_empty():
    recs = da.absorb_report([_doc("r1", "blank")], **_seams({"blank": []}))
    assert recs == []


def test_absorb_report_skips_an_unreadable_attachment():
    pages = {"a1": [{"page_num": 1, "text": "occ"}], "a2": [{"page_num": 1, "text": "ana"}]}
    seams = _seams(pages, unreadable=("a2",))
    recs = da.absorb_report([_doc("r1", "a1"), _doc("r1", "a2")], **seams)
    # Only a1's occurrence segment survives; the unreadable a2 contributed nothing.
    assert [(r.occurrence, r.analysis) for r in recs] == [(True, False)]


def test_one_corrupt_attachment_does_not_sink_the_report():
    # A PDF that fails to parse is isolated — the report's other attachments still
    # route (Greptile P1).
    pages = {"good": [{"page_num": 1, "text": "ana trend"}], "bad": []}
    seams = _seams(pages, unparseable=("bad",))
    recs = da.absorb_report([_doc("r1", "bad"), _doc("r1", "good")], **seams)
    assert [(r.occurrence, r.analysis) for r in recs] == [(False, True)]  # only "good" survived
    assert recs[0].chunks[0]["text"] == "ana trend"


def test_absorb_documents_groups_by_report_id_in_first_seen_order():
    pages = {"a1": [{"page_num": 1, "text": "occ"}],
             "a2": [{"page_num": 1, "text": "ana"}],
             "b1": [{"page_num": 1, "text": "occ ana sitrep"}]}  # both labels
    docs = [_doc("r1", "a1"), _doc("r2", "b1"), _doc("r1", "a2")]  # r1 split across the list
    recs = da.absorb_documents(docs, **_seams(pages))
    # r1 (its two attachments concatenated) comes first, then r2.
    assert [r.external_id for r in recs] == ["r1", "r1", "r2"]
    assert (recs[2].occurrence, recs[2].analysis) == (True, True)  # "both"
