"""ReliefWeb gx adapter (C-1661 slice 4): the per-segment fan-out builder and the
thin GXSource glue. The absorber itself is tested in test_document_absorber; here
we pin the silver-dict shape, the per-segment externalId, and the envelope that
rides inside signalInput (which IntakeRecord.from_signal_input decodes back)."""

import json

from clear_pipeline.defs.gx_pipeline.reliefweb_source import ReliefWebGXSource
from clear_pipeline.defs.knowledgebase._pdf_extract import extract_pages
from clear_pipeline.defs.run_limits import MAX_RUNTIME_TAG
from clear_pipeline.providers.document import ImageRef, Segment
from clear_pipeline.providers.intake_record import IntakeRecord, with_signal_media
from clear_pipeline.providers.kb_sources import reliefweb


def _chunk(i, text, p0, p1):
    return {"chunk_index": i, "page_start": p0, "page_end": p1, "text": text}


def _seg_record(report_id, idx, occ, ana, chunks, images=()):
    seg = Segment(occ, ana, tuple(chunks), tuple(images))
    return IntakeRecord.from_segment(seg, source="reliefweb", external_id=report_id,
                                     segment_index=idx, published_at="2026-11-01",
                                     url="https://reliefweb.int/r", title="Sudan sitrep",
                                     country_ids=["loc-sdn"])


def _img(page):
    return ImageRef(page=page, s3_key=f"s3://f/{page}.png", content_hash=f"h{page}",
                    kind_hint="chart", is_full_page=False, bbox=(0.0, 0.0, 1.0, 1.0))


def test_segment_external_id_is_prefixed_and_per_segment():
    assert reliefweb.segment_external_id("rw-9", 2) == "reliefweb:rw-9#s2"
    assert reliefweb.segment_external_id("rw-9", 0).startswith(reliefweb.ID_PREFIX)


def test_build_segment_signal_inputs_shape_and_identity():
    recs = [_seg_record("rw-1", 0, True, False, [_chunk(0, "occ", 1, 1)]),
            _seg_record("rw-1", 1, False, True, [_chunk(0, "ana", 2, 2)])]
    segments = reliefweb.serialize_segments(recs)
    sis = reliefweb.build_segment_signal_inputs("rw-1", segments, source_id="src-9")
    assert [si["externalId"] for si in sis] == ["reliefweb:rw-1#s0", "reliefweb:rw-1#s1"]
    assert all(si["sourceId"] == "src-9" for si in sis)
    assert sis[0]["description"] == "occ" and sis[0]["title"] == "Sudan sitrep"
    assert sis[0]["countryIds"] == ["loc-sdn"]
    # The envelope rides inside each signalInput.
    assert sis[0]["_envelope"]["occurrence"] is True and sis[0]["_envelope"]["analysis"] is False
    assert [c["text"] for c in sis[1]["_envelope"]["chunks"]] == ["ana"]


def test_segment_signal_input_carries_required_rawData():
    # clear-api's CreateSignalInput requires `rawData: JSON!`. Without it, every
    # segment createSignal 400s ("Field rawData of required type JSON! was not
    # provided") — observed on the dev gx run. rawData must be present, non-null,
    # describe the segment, and survive the strip to clear-api (it is NOT the
    # envelope, which is stripped).
    rec = _seg_record("rw-1", 0, True, False, [_chunk(0, "occ", 1, 1)])
    [si] = reliefweb.build_segment_signal_inputs("rw-1", reliefweb.serialize_segments([rec]), "src-9")
    assert si["rawData"] is not None
    assert si["rawData"]["report_id"] == "rw-1" and si["rawData"]["segment_index"] == 0
    assert si["rawData"]["occurrence"] is True and si["rawData"]["analysis"] is False
    # Survives the envelope strip — it is a real clear-api field, not framing.
    rebuilt = IntakeRecord.from_signal_input(si, external_id=si["externalId"], source="reliefweb")
    pushed = rebuilt.to_signal_input()
    assert pushed["rawData"] == si["rawData"] and "_envelope" not in pushed


def test_envelope_decodes_back_through_from_signal_input():
    # The full encode→decode loop: absorb record → serialize → silver dict → the
    # factory rebuilds the record from signalInput and gets the envelope back.
    rec = _seg_record("rw-1", 3, True, True, [_chunk(0, "both", 5, 6)], images=(_img(5),))
    [si] = reliefweb.build_segment_signal_inputs("rw-1", reliefweb.serialize_segments([rec]), "src-1")
    rebuilt = IntakeRecord.from_signal_input(si, external_id=si["externalId"], source="reliefweb")
    assert rebuilt.pre_routed and (rebuilt.occurrence, rebuilt.analysis) == (True, True)
    assert [c["text"] for c in rebuilt.chunks] == ["both"]
    assert rebuilt.images == [_img(5)]
    assert rebuilt.segment_index == 3
    assert "_envelope" not in rebuilt.to_signal_input()  # stripped before clear-api


def test_figure_crops_surface_as_signal_media():
    rec = _seg_record("rw-1", 0, True, False, [_chunk(0, "occ", 1, 2)], images=(_img(1), _img(2)))
    [si] = reliefweb.build_segment_signal_inputs("rw-1", reliefweb.serialize_segments([rec]), "src-9")
    rebuilt = IntakeRecord.from_signal_input(si, external_id="reliefweb:rw-1#s0", source="reliefweb")
    pushed = with_signal_media(rebuilt.to_signal_input(), rebuilt)
    assert pushed["media"] == ["s3://f/1.png", "s3://f/2.png"]
    assert "_envelope" not in pushed


def test_a_segment_without_figures_gets_no_media():
    rec = _seg_record("rw-2", 0, True, False, [_chunk(0, "occ", 1, 1)])
    [si] = reliefweb.build_segment_signal_inputs("rw-2", reliefweb.serialize_segments([rec]), "src-9")
    rebuilt = IntakeRecord.from_signal_input(si, external_id="reliefweb:rw-2#s0", source="reliefweb")
    pushed = with_signal_media(rebuilt.to_signal_input(), rebuilt)
    assert "media" not in pushed


def test_apply_envelope_restores_from_the_separate_column():
    # The factory's route/context path: signalInput is CLEAN, the envelope arrives
    # in a separate column and is applied.
    rec = _seg_record("rw-1", 1, False, True, [_chunk(0, "x", 1, 1)])
    payload = rec.envelope_payload()
    clean = IntakeRecord.from_signal_input({"externalId": "reliefweb:rw-1#s1", "title": "t"},
                                           external_id="reliefweb:rw-1#s1", source="reliefweb")
    assert not clean.pre_routed  # nothing yet
    clean.apply_envelope(payload)
    assert clean.pre_routed and clean.analysis is True
    assert [c["text"] for c in clean.chunks] == ["x"] and clean.segment_index == 1
    clean.apply_envelope(None)  # no-op for a signal row
    assert clean.pre_routed  # unchanged


# ── Thin adapter glue ────────────────────────────────────────────────────────
def test_adapter_to_silver_inputs_delegates_to_the_builder():
    src = ReliefWebGXSource()
    record = {"report_id": "rw-7", "published_at": "2026-11-01", "docs": []}
    extraction = {"segments": reliefweb.serialize_segments(
        [_seg_record("rw-7", 0, True, False, [_chunk(0, "occ", 1, 1)])])}
    sis = src.to_silver_inputs(record, "src-7", extraction)
    assert [si["externalId"] for si in sis] == ["reliefweb:rw-7#s0"]


def test_adapter_raw_bytes_round_trips_and_ids():
    src = ReliefWebGXSource()
    record = {"report_id": "rw-7", "published_at": "2026-11-01T00:00:00Z", "docs": []}
    assert json.loads(src.raw_bytes(record)) == record
    assert src.parse(src.raw_bytes(record)) == record
    assert src.external_id(record) == "reliefweb:rw-7"
    assert src.published_at(record) == "2026-11-01T00:00:00Z"
    assert src.id_prefix == "reliefweb:" and src.source == "reliefweb"


# ── extract: the figure-crop seam (C-1661 activation) ─────────────────────────
class _FakeS3:
    def __init__(self):
        self.puts = []

    def put_object(self, *, Bucket, Key, Body, ContentType):
        self.puts.append({"Bucket": Bucket, "Key": Key, "Body": Body, "ContentType": ContentType})


_DOC = {"source": "reliefweb", "report_id": "rw-1", "pdf_s3_key": "s3/rw-1.pdf",
        "title": "T", "published_at": "2026-11-01"}


def _patch_extract(monkeypatch, *, figures, captured):
    s3 = _FakeS3()
    monkeypatch.setenv("S3_BUCKET", "bkt")
    monkeypatch.setattr("clear_pipeline.providers.s3.s3_client", lambda: s3)
    monkeypatch.setattr(
        "clear_pipeline.defs.knowledgebase.figure_capture.figures_enabled", lambda: figures)
    monkeypatch.setattr(
        "clear_pipeline.providers.document_absorber.absorb_report",
        lambda docs, **kw: captured.update(kw, docs=docs) or [])
    return s3


def test_extract_passes_no_cropper_when_figures_disabled(monkeypatch):
    captured: dict = {}
    _patch_extract(monkeypatch, figures=False, captured=captured)
    ReliefWebGXSource().extract({"report_id": "rw-1", "docs": [_DOC]})
    assert captured["crop_pdf"] is None  # off → absorber crops nothing


def test_extract_wires_crop_and_content_addressed_store_when_enabled(monkeypatch):
    captured: dict = {}
    s3 = _patch_extract(monkeypatch, figures=True, captured=captured)
    # Capture what the crop closure delegates to crop_pdf_bytes.
    seen: dict = {}
    monkeypatch.setattr(
        "clear_pipeline.providers.document.crop_pdf_bytes",
        lambda pdf, *, store, page_offset, seen_hashes, limit=None, log=None: seen.update(
            store=store, offset=page_offset, hashes=seen_hashes, limit=limit) or ([], 0))

    ReliefWebGXSource().extract({"report_id": "rw-1", "docs": [_DOC]})
    crop_pdf = captured["crop_pdf"]
    assert crop_pdf is not None  # on → the cropper is wired

    # The closure forwards the page offset + the shared dedupe set.
    shared: set = {"existing"}
    crop_pdf(b"PDFBYTES", 5, shared)
    assert seen["offset"] == 5 and seen["hashes"] is shared

    # Its store uploads a content-addressed key under the report, and returns it.
    key = seen["store"](b"PNGBYTES", 3, "deadbeef")
    assert key == "reliefweb/gx/figures/rw-1/0003-deadbeef.png"
    assert s3.puts == [{"Bucket": "bkt", "Key": key, "Body": b"PNGBYTES",
                        "ContentType": "image/png"}]


def test_extraction_version_busts_cache_when_figures_toggles(monkeypatch):
    # `_extract` caches by extraction_version, so the figure setting must be part
    # of it — else a report extracted with figures OFF keeps empty images forever.
    src = ReliefWebGXSource()
    monkeypatch.setattr(
        "clear_pipeline.defs.knowledgebase.figure_capture.figures_enabled", lambda: False)
    assert src.extraction_version == reliefweb.EXTRACTION_VERSION
    monkeypatch.setattr(
        "clear_pipeline.defs.knowledgebase.figure_capture.figures_enabled", lambda: True)
    assert src.extraction_version == f"{reliefweb.EXTRACTION_VERSION}+fig"
    assert src.extraction_version != reliefweb.EXTRACTION_VERSION  # distinct → re-extract


def test_envelope_carries_doc_text_country_and_publisher():
    # The fields the context branch's reused enrich + datapoint extraction need —
    # full report text, country, publisher — survive serialize → silver → rebuild.
    rec = IntakeRecord.from_segment(
        Segment(True, True, (_chunk(0, "x", 1, 1),), ()),
        source="reliefweb", external_id="rw-1", segment_index=0, published_at="2026-11-01",
        doc_text="[page 1]\nfull report text", country_iso3="sdn",
        publisher_name="OCHA", publisher_homepage="https://ocha.org",
    )
    [si] = reliefweb.build_segment_signal_inputs("rw-1", reliefweb.serialize_segments([rec]), "src-1")
    rebuilt = IntakeRecord.from_signal_input(si, external_id=si["externalId"], source="reliefweb")
    assert rebuilt.doc_text == "[page 1]\nfull report text" and rebuilt.country_iso3 == "sdn"
    assert rebuilt.publisher_name == "OCHA" and rebuilt.publisher_homepage == "https://ocha.org"
    assert "_envelope" not in rebuilt.to_signal_input()


def test_extraction_version_is_v2_so_pre_change_reports_reabsorb():
    # Bumped for the new carried fields (doc_text/country/publisher): a report
    # extracted under v1 keys a different revision, so `_extract` re-absorbs it with
    # the fields instead of reusing a field-less blob and skipping enrich/datapoints.
    assert reliefweb.EXTRACTION_VERSION == "reliefweb-absorb-v2"


# ── publisher-per-report attribution (C-1661; reliefweb is an aggregator) ──────
def test_to_silver_inputs_attributes_to_the_report_publisher(monkeypatch):
    seen: dict = {}

    def fake_resolve(*, name, homepage=None, mark_trusted=False):
        seen.update(name=name, homepage=homepage)
        return "src-ocha"

    monkeypatch.setattr("clear_pipeline.providers.clear_api.resolve_data_source", fake_resolve)
    extraction = {"segments": reliefweb.serialize_segments(
        [_seg_record("rw-7", 0, True, False, [_chunk(0, "occ", 1, 1)])])}
    record = {"report_id": "rw-7", "published_at": "2026-11-01",
              "docs": [{"publisher_name": "OCHA", "publisher_homepage": "https://ocha.org"}]}
    sis = ReliefWebGXSource().to_silver_inputs(record, "unused-factory-id", extraction)
    assert seen == {"name": "OCHA", "homepage": "https://ocha.org"}  # publisher resolved
    assert all(si["sourceId"] == "src-ocha" for si in sis)          # not a "reliefweb" id


def test_api_source_id_is_empty_and_no_fixed_source_required():
    # ReliefWeb is an aggregator: no fixed data_sources row, so api_source_id makes
    # NO clear-api call and the deploy check skips it.
    src = ReliefWebGXSource()
    assert src.api_source_id() == ""
    assert src.requires_data_source_row is False


# ── per-report country anchor (C-1661; silver requires a location) ────────────
def test_to_silver_inputs_anchors_segments_at_the_report_country(monkeypatch):
    monkeypatch.setattr("clear_pipeline.providers.clear_api.resolve_data_source", lambda **_k: "src-x")
    monkeypatch.setattr(
        "clear_pipeline.providers.clear_api.resolve_country_location_id_by_iso3",
        lambda iso3: "loc-country-sdn" if iso3 == "sdn" else None,
    )
    extraction = {"segments": reliefweb.serialize_segments(
        [_seg_record("rw-7", 0, True, False, [_chunk(0, "occ", 1, 1)])])}
    record = {"report_id": "rw-7", "published_at": "2026-11-01",
              "docs": [{"publisher_name": "OCHA", "country_iso3": "sdn"}]}
    sis = ReliefWebGXSource().to_silver_inputs(record, "unused", extraction)
    # The country location id anchors every segment (so the silver location check
    # passes — a document has no lat/lng at silver).
    assert all(si["countryIds"] == ["loc-country-sdn"] for si in sis)


def test_build_segment_signal_inputs_country_location_id_becomes_country_ids():
    segs = reliefweb.serialize_segments([_seg_record("rw-1", 0, True, False, [_chunk(0, "x", 1, 1)])])
    sis = reliefweb.build_segment_signal_inputs("rw-1", segs, "src", country_location_id="loc-sdn")
    assert sis[0]["countryIds"] == ["loc-sdn"]


def test_reliefweb_anchors_at_country_not_district():
    assert ReliefWebGXSource().resolves_district is False


def _patch_cropper(monkeypatch, ref_counts):
    calls: list[dict] = []

    def fake(pdf, *, store, page_offset, seen_hashes, limit=None, log=None):
        calls.append({"pdf": pdf, "offset": page_offset, "limit": limit})
        return [object()] * ref_counts[len(calls) - 1], 0

    monkeypatch.setattr("clear_pipeline.providers.document.crop_pdf_bytes", fake)
    return calls


def test_extract_parses_each_pdf_in_an_isolated_worker(monkeypatch):
    captured: dict = {}
    _patch_extract(monkeypatch, figures=False, captured=captured)
    seen: list[bytes] = []
    monkeypatch.setattr(
        "clear_pipeline.defs.knowledgebase._pdf_isolate.extract_pages_resilient",
        lambda pdf_bytes, log=None: seen.append(pdf_bytes) or [{"page_num": 1, "text": "p"}])

    ReliefWebGXSource().extract({"report_id": "rw-1", "docs": [_DOC]})

    assert captured["extract_pages"] is not extract_pages
    assert captured["extract_pages"](b"%PDF") == [{"page_num": 1, "text": "p"}]
    assert seen == [b"%PDF"]


def test_extract_gives_the_absorber_a_logger_so_a_skipped_pdf_is_visible(monkeypatch):
    captured: dict = {}
    _patch_extract(monkeypatch, figures=False, captured=captured)
    ReliefWebGXSource().extract({"report_id": "rw-1", "docs": [_DOC]})
    assert captured["log"] is not None


def test_figure_capture_stops_at_the_per_report_cap(monkeypatch):
    captured: dict = {}
    _patch_extract(monkeypatch, figures=True, captured=captured)
    monkeypatch.setattr(
        "clear_pipeline.defs.knowledgebase.figure_capture.figures_per_report_cap", lambda: 3)
    calls = _patch_cropper(monkeypatch, [2, 1])

    ReliefWebGXSource().extract({"report_id": "rw-1", "docs": [_DOC]})
    crop_pdf = captured["crop_pdf"]
    shared: set = set()

    assert len(crop_pdf(b"one", 0, shared)[0]) == 2
    assert len(crop_pdf(b"two", 4, shared)[0]) == 1
    assert crop_pdf(b"three", 9, shared) == ([], 0)

    assert [c["pdf"] for c in calls] == [b"one", b"two"]


def test_the_figure_cap_counts_down_across_a_reports_attachments(monkeypatch):
    captured: dict = {}
    _patch_extract(monkeypatch, figures=True, captured=captured)
    monkeypatch.setattr(
        "clear_pipeline.defs.knowledgebase.figure_capture.figures_per_report_cap", lambda: 40)
    calls = _patch_cropper(monkeypatch, [12, 5])

    ReliefWebGXSource().extract({"report_id": "rw-1", "docs": [_DOC]})
    crop_pdf = captured["crop_pdf"]
    crop_pdf(b"one", 0, set())
    crop_pdf(b"two", 7, set())

    assert [c["limit"] for c in calls] == [40, 28]


def _gx_job(source):
    from clear_pipeline.defs.gx_pipeline.factory import build_gx_source_assets

    return next(d for d in build_gx_source_assets(source)
                if getattr(d, "name", None) == f"{source.source}_gx")


def test_the_reliefweb_gx_job_is_tagged_heavy_so_the_queue_admits_one(monkeypatch):
    monkeypatch.setenv("CLEAR_API_URL", "http://clear-api.test")
    tags = _gx_job(ReliefWebGXSource()).tags
    assert tags["clear/weight"] == "heavy"
    assert tags[MAX_RUNTIME_TAG] == "21600"


def test_a_source_that_declares_no_run_tags_keeps_only_its_runtime_cap(monkeypatch):
    monkeypatch.setenv("CLEAR_API_URL", "http://clear-api.test")
    from clear_pipeline.defs.gx_pipeline.sources import ACLEDGXSource

    tags = _gx_job(ACLEDGXSource()).tags
    assert "clear/weight" not in tags
    assert MAX_RUNTIME_TAG in tags
