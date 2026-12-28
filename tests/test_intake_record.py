"""IntakeRecord — the source-agnostic silver contract the router forks on
(C-1445 slice 1; providers/intake_record.py). V0 is a byte-identical
projection: it retains the source signal_input and re-emits it unchanged,
exposing the routing surface as typed fields.
"""

import pytest

from clear_pipeline.providers.intake_record import (
    MAX_MEDIA_PER_SIGNAL,
    IntakeRecord,
    to_signal_input,
    with_signal_media,
)


def _full_signal_input() -> dict:
    """A CreateSignalInput with every field a silver stage populates — the
    normalized surface, the location anchors, and the extract_event output."""
    return {
        "sourceId": "src-123",
        "externalId": "dataminr:abc",   # the <source>:-prefixed id — clear-api framing
        "rawData": {"alertId": "abc", "k": "v"},
        "publishedAt": "2026-11-01T00:00:00Z",
        "url": "http://example/abc",
        "title": "Clashes in Gezira",
        "description": "Heavy fighting reported overnight",
        "casualties": 4,
        "lat": 14.1,
        "lng": 33.4,
        "geoparsedData": {"display_name": "Gezira, Sudan"},
        # extract_event output (extracted_signal_fields)
        "severity": 3,
        "startDate": "2026-10-30",
        "startDateAccuracy": "DAY",
        "endDate": "2026-11-01",
        "endDateAccuracy": "DAY",
        "magnitude": 1200.0,
        "magnitudeUnit": "people",
        "actors": ["RSF", "SAF"],
        "countryIds": ["loc-sdn"],
        "rawS3Key": "raw/dataminr/2026/abc.json",
    }


def test_to_signal_input_returns_the_retained_dict_unchanged():
    si = _full_signal_input()
    rec = IntakeRecord.from_signal_input(si, external_id="abc", source="dataminr")
    # Byte-identical AND the same object — V0 is a pure pass-through on the
    # event-branch side, so the medallion is unchanged downstream.
    assert rec.to_signal_input() is si
    assert rec.to_signal_input() == si
    assert to_signal_input(rec) is si  # module-level seam mirrors the method


def test_typed_fields_project_the_whole_surface():
    si = _full_signal_input()
    rec = IntakeRecord.from_signal_input(si, external_id="abc", source="dataminr")
    assert rec.external_id == "abc"      # the row key, NOT "dataminr:abc"
    assert rec.source == "dataminr"
    assert rec.published_at == "2026-11-01T00:00:00Z"
    assert rec.title == "Clashes in Gezira"
    assert rec.lead == "Heavy fighting reported overnight"
    assert rec.url == "http://example/abc"
    assert rec.raw_data == {"alertId": "abc", "k": "v"}
    assert (rec.lat, rec.lng) == (14.1, 33.4)
    assert rec.geoparsed_data == {"display_name": "Gezira, Sudan"}
    assert rec.country_ids == ["loc-sdn"]
    assert rec.severity == 3
    assert rec.casualties == 4
    assert rec.event_span == ("2026-10-30", "2026-11-01")
    assert (rec.start_date_accuracy, rec.end_date_accuracy) == ("DAY", "DAY")
    assert rec.magnitude == 1200.0 and rec.magnitude_unit == "people"
    assert rec.actors == ["RSF", "SAF"]


def test_external_id_is_the_row_key_not_the_prefixed_signal_id():
    """The prefixed `externalId` ("dataminr:abc") is clear-api framing and stays
    only in `signal_input`; the record's `external_id` is the unprefixed row key."""
    si = _full_signal_input()
    rec = IntakeRecord.from_signal_input(si, external_id="abc", source="dataminr")
    assert rec.external_id == "abc"
    assert rec.signal_input["externalId"] == "dataminr:abc"


def test_published_at_comes_from_the_dict():
    si = _full_signal_input()
    rec = IntakeRecord.from_signal_input(si, external_id="abc", source="dataminr")
    assert rec.published_at == "2026-11-01T00:00:00Z"  # from si["publishedAt"]


def test_minimal_input_leaves_optional_fields_none():
    """A sparse signal_input (no extraction, no coords) projects to Nones/empties,
    never KeyErrors — matching `.get(...)` semantics the silver df relied on."""
    si = {"externalId": "darfur24:1", "title": "t", "description": None, "locationId": "loc-x"}
    rec = IntakeRecord.from_signal_input(si, external_id="1", source="darfur24")
    assert rec.title == "t"
    assert rec.lead is None
    assert rec.severity is None
    assert rec.lat is None and rec.lng is None
    assert rec.geoparsed_data is None
    assert rec.location_id == "loc-x"
    assert rec.country_ids == []       # absent countryIds -> [], not None
    assert rec.actors is None
    assert rec.event_span == (None, None)
    assert rec.to_signal_input() is si


def test_unknown_severity_projects_to_none_not_an_invented_floor():
    si = {"externalId": "s:1", "title": "t", "severity": None}
    rec = IntakeRecord.from_signal_input(si, external_id="1", source="s")
    assert rec.severity is None


def test_routing_surface_excludes_the_retained_signal_input():
    """The router reads the bounded surface (§4), never the full document /
    retained dict."""
    si = _full_signal_input()
    rec = IntakeRecord.from_signal_input(si, external_id="abc", source="dataminr")
    surface = rec.routing_surface()
    assert "signal_input" not in surface
    assert "rawData" not in surface
    assert surface["title"] == "Clashes in Gezira"
    assert surface["event_start"] == "2026-10-30"
    assert surface["event_end"] == "2026-11-01"
    assert surface["severity"] == 3
    # Classification fields are None until the classify stage folds on (slice 3).
    assert surface["event_type"] is None
    assert surface["relevance"] is None


def test_classification_fields_default_none_and_are_settable():
    si = _full_signal_input()
    rec = IntakeRecord.from_signal_input(si, external_id="abc", source="dataminr")
    assert (rec.event_type, rec.relevance, rec.glide_code) == (None, None, None)
    rec.event_type, rec.relevance, rec.glide_code = "conflict", 0.9, "cv"
    assert rec.routing_surface()["event_type"] == "conflict"
    assert rec.routing_surface()["relevance"] == 0.9


@pytest.mark.parametrize("anchor", [
    {"locationId": "loc-1"},
    {"lat": 15.6, "lng": 32.5},
    {"geoparsedData": {"display_name": "Khartoum, Sudan"}},
    {"countryIds": ["loc-sdn"]},
])
def test_each_location_anchor_shape_round_trips(anchor):
    si = {"externalId": "s:1", "title": "t", **anchor}
    rec = IntakeRecord.from_signal_input(si, external_id="1", source="s")
    assert rec.to_signal_input() == si


# ── Document-segment intake (C-1661 slice 3) ─────────────────────────────────
from clear_pipeline.providers.document import ImageRef, Segment  # noqa: E402


def _chunk(i: int, text: str, p0: int, p1: int) -> dict:
    return {"chunk_index": i, "page_start": p0, "page_end": p1, "text": text}


def _img(page: int) -> ImageRef:
    return ImageRef(page=page, s3_key=f"s3://f/{page}.png", content_hash=f"h{page}",
                    kind_hint="chart", is_full_page=False, bbox=(0.0, 0.0, 1.0, 1.0))


def _segment(occ: bool, ana: bool, *, chunks=None, images=()) -> Segment:
    chunks = chunks or (_chunk(0, "para one", 1, 1), _chunk(1, "para two", 1, 2))
    return Segment(occ, ana, tuple(chunks), tuple(images))


def test_from_segment_carries_the_envelope_and_the_intake_route():
    seg = _segment(True, False, images=(_img(1),))
    rec = IntakeRecord.from_segment(
        seg, source="reliefweb", external_id="rw-999", segment_index=2,
        published_at="2026-11-01T00:00:00Z", url="http://x/999", title="Sudan sitrep",
        country_ids=["loc-sdn"],
    )
    assert (rec.source, rec.external_id, rec.segment_index) == ("reliefweb", "rw-999", 2)
    assert rec.chunks == list(seg.chunks)       # the parsed payload travels on the record
    assert rec.images == [seg.images[0]]
    assert (rec.occurrence, rec.analysis) == (True, False)  # routed at intake
    assert rec.pre_routed is True
    assert rec.lead == seg.text                 # defaults to the segment's text
    assert rec.country_ids == ["loc-sdn"]


def test_from_segment_lead_can_be_overridden():
    rec = IntakeRecord.from_segment(
        _segment(False, True), source="reliefweb", external_id="rw-1",
        segment_index=0, lead="short summary",
    )
    assert rec.lead == "short summary"


@pytest.mark.parametrize("occ,ana", [(True, False), (False, True), (True, True), (False, False)])
def test_from_segment_carries_each_route_combination(occ, ana):
    rec = IntakeRecord.from_segment(
        _segment(occ, ana), source="reliefweb", external_id="rw-1", segment_index=0,
    )
    assert (rec.occurrence, rec.analysis) == (occ, ana)
    assert rec.pre_routed is True  # a document segment is always pre-routed, even 'neither'


def test_from_segment_has_no_signal_input_yet():
    # Event-branch materialization is slice 4; a document segment carries no
    # retained clear-api dict.
    rec = IntakeRecord.from_segment(
        _segment(True, False), source="reliefweb", external_id="rw-1", segment_index=0,
    )
    assert rec.to_signal_input() == {}


def test_signal_record_is_not_pre_routed():
    # A gate-routed source leaves occurrence/analysis None → the cascade decides.
    rec = IntakeRecord.from_signal_input({"externalId": "s:1", "title": "t"},
                                         external_id="1", source="dataminr")
    assert rec.pre_routed is False
    assert rec.chunks == [] and rec.images == [] and rec.segment_index is None


def test_envelope_round_trips_through_the_signalinput_dict():
    seg = _segment(True, False, images=(_img(1),))
    rec = IntakeRecord.from_segment(seg, source="reliefweb", external_id="rw-1",
                                    segment_index=2, published_at="2026-11-01", title="t")
    si = {"externalId": "reliefweb:rw-1#s2", "title": "t", "description": "d",
          "_envelope": rec.envelope_payload()}
    rebuilt = IntakeRecord.from_signal_input(si, external_id="rw-1#s2", source="reliefweb")
    assert rebuilt.chunks == list(seg.chunks) and rebuilt.images == list(seg.images)
    assert (rebuilt.occurrence, rebuilt.analysis, rebuilt.segment_index) == (True, False, 2)
    assert rebuilt.pre_routed
    # The envelope is stripped from the retained dict → never reaches clear-api.
    assert "_envelope" not in rebuilt.signal_input
    assert rebuilt.to_signal_input() == {"externalId": "reliefweb:rw-1#s2", "title": "t", "description": "d"}


def test_media_keys_are_the_image_s3_keys_deduped_in_order():
    seg = _segment(True, False, images=(_img(1), _img(2), _img(1)))
    rec = IntakeRecord.from_segment(seg, source="reliefweb", external_id="rw-1", segment_index=0)
    assert rec.media_keys() == ["s3://f/1.png", "s3://f/2.png"]


def test_media_keys_are_capped_at_the_low_guard():
    seg = _segment(True, False, images=tuple(_img(p) for p in range(MAX_MEDIA_PER_SIGNAL + 5)))
    rec = IntakeRecord.from_segment(seg, source="reliefweb", external_id="rw-1", segment_index=0)
    assert len(rec.media_keys()) == MAX_MEDIA_PER_SIGNAL


def test_media_keys_empty_for_a_signal_record_without_images():
    rec = IntakeRecord.from_signal_input({"externalId": "s:1", "title": "t"}, external_id="1", source="dataminr")
    assert rec.media_keys() == []


def test_with_signal_media_adds_the_keys_for_a_record_with_images():
    seg = _segment(True, False, images=(_img(1), _img(2)))
    rec = IntakeRecord.from_segment(seg, source="reliefweb", external_id="rw-1", segment_index=0)
    assert with_signal_media({"externalId": "reliefweb:rw-1#s0"}, rec) == {
        "externalId": "reliefweb:rw-1#s0", "media": ["s3://f/1.png", "s3://f/2.png"],
    }


def test_with_signal_media_leaves_a_record_without_images_untouched():
    rec = IntakeRecord.from_signal_input({"externalId": "s:1"}, external_id="1", source="dataminr")
    assert with_signal_media({"externalId": "s:1"}, rec) == {"externalId": "s:1"}


def test_with_signal_media_does_not_overwrite_an_existing_media_field():
    seg = _segment(True, False, images=(_img(9),))
    rec = IntakeRecord.from_segment(seg, source="reliefweb", external_id="rw-1", segment_index=0)
    assert with_signal_media({"media": ["kept"]}, rec) == {"media": ["kept"]}


def test_with_signal_media_skips_an_analysis_only_segment_even_with_figures():
    seg = _segment(False, True, images=(_img(1), _img(2)))
    rec = IntakeRecord.from_segment(seg, source="reliefweb", external_id="rw-1", segment_index=0)
    assert with_signal_media({"externalId": "reliefweb:rw-1#s0"}, rec) == {"externalId": "reliefweb:rw-1#s0"}


def test_signalinput_without_envelope_is_unchanged():
    rec = IntakeRecord.from_signal_input({"externalId": "s:1", "title": "t"},
                                         external_id="1", source="dataminr")
    assert rec.chunks == [] and rec.images == [] and rec.segment_index is None
    assert rec.occurrence is None and rec.pre_routed is False
