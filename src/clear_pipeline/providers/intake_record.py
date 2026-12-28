"""The **intake record** — the source-agnostic, per-item artifact the ingestion
router forks on (C-1445; design: docs/ingestion-router-design.md §3).

Today each source's medallion emits a clear-api ``CreateSignalInput`` the
whole way (``signal_input`` at silver, a ``<source>_signals`` gold table,
``createSignal`` at push). That fuses two things the router needs separate:

  * **absorb + extract** — normalize a raw item and run ``extract_event``
    on it. Every property that belongs to the *single item* is pulled here;
    this is type-agnostic and useful to *both* the event and context
    pipelines. (Grouping items together is a later, branch-specific stage.)
  * **Signal materialization** — the clear-api framing (``sourceId``, the
    ``<source>:``-prefixed ``externalId``, ``rawS3Key``) and everything the
    event branch does with it.

``IntakeRecord`` names the first half: the canonical form every source is
reduced to **at intake**, before anything forks. It is the router's input
surface and the single parse/classify artifact both branches reuse.

**V0 scope (slice 1 of C-1445 — no behavior change).** This record *retains*
the source ``signal_input`` verbatim and ``to_signal_input()`` returns it
unchanged, so the event branch is byte-for-byte identical to today. The typed
fields below are a **read-only projection** of that dict — the bounded routing
surface the Jev/LLM router (slice 2) reads without touching the full document.
Inverting ownership (building the clear-api input *from* the intake record
instead of retaining it) is deliberately left to a later slice; the per-source
``to_silver_input`` code is untouched here.

``event_type`` / ``relevance`` / ``glide_code`` are populated by the
``classify`` stage, which still runs after silver in V0; they are ``None`` on a
freshly absorbed record until classification folds onto the record (slice 3).

**Document segments (C-1661 slice 3).** A document source (ReliefWeb, manual
uploads) does not reduce to one item — a report fans out into **segments**
(runs of chunks sharing one occurrence/analysis label; see
``providers.document``). Each segment becomes one intake record via
:meth:`IntakeRecord.from_segment`, which — unlike ``from_signal_input`` — builds
the record *from* the parsed envelope rather than from a retained clear-api dict
(the "invert ownership" this module defers for signal sources). Such a record
**carries its envelope**: the segment's ``chunks`` and figure ``images``, so the
context branch embeds them without re-parsing the PDF, and the event branch has
the images too. It also classifies *at intake* (per chunk), so it carries its
own ``occurrence`` / ``analysis`` route rather than leaving the gate cascade to
decide — ``pre_routed`` is True. Building its ``signal_input`` for the event
branch is slice 4 (the absorber), so ``to_signal_input`` is empty until then.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from clear_pipeline.providers.document import ImageRef, Segment

# The key under which a document segment's envelope rides inside the factory's
# ``signalInput`` dict (the one column the silver → route → context DataFrames
# carry whole). Stripped before anything reaches clear-api — see
# :meth:`IntakeRecord.to_signal_input`.
_ENVELOPE_KEY = "_envelope"

MAX_MEDIA_PER_SIGNAL = 12


def _decode_images(dicts: list[dict]) -> list["ImageRef"]:
    """Rebuild ``ImageRef``s from their serialized dicts (imported lazily to keep
    ``intake_record`` out of the ``document → router → intake_record`` cycle).
    ``bbox`` round-trips through JSON/parquet as a list, so coerce it back."""
    from clear_pipeline.providers.document import ImageRef

    out: list[ImageRef] = []
    for d in dicts:
        d = dict(d)
        b = d.get("bbox")
        d["bbox"] = tuple(b) if b is not None else None
        out.append(ImageRef(**d))
    return out


@dataclass
class IntakeRecord:
    """A normalized, extracted item, independent of whether it becomes a
    clear-api Signal (event branch) or context (knowledgebase branch).

    Holds only properties of the *single item* — grouping across items is a
    downstream, branch-specific stage. Construct via :meth:`from_signal_input`;
    read the typed fields for routing; call :meth:`to_signal_input` to get the
    clear-api input the event branch materializes (V0: the retained source
    dict, unchanged)."""

    # ── identity / provenance ────────────────────────────────────────────
    external_id: str          # the row key — unprefixed `source.external_id(record)`
    source: str               # DataSource name (dataminr, acled, …)
    published_at: str | None   # ISO-8601 issue time — feeds ALERTING, not routing

    # ── normalized surface (title · lead · metadata) ─────────────────────
    title: str | None = None
    lead: str | None = None            # == clear-api `description`
    url: str | None = None
    raw_data: Any = None               # the verbatim source payload (metadata)

    # ── location anchors (any one lets a branch place the item) ──────────
    lat: float | None = None
    lng: float | None = None
    geoparsed_data: dict | None = None
    location_id: str | None = None
    country_ids: list[str] = field(default_factory=list)

    # ── extraction (extract_event output; already run inside silver) ─────
    severity: int | None = None        # 1-5, or None when unknown
    start_date: str | None = None
    start_date_accuracy: str | None = None
    end_date: str | None = None
    end_date_accuracy: str | None = None
    magnitude: float | None = None
    magnitude_unit: str | None = None
    actors: list[str] | None = None
    casualties: int | None = None

    # ── classification (filled by the classify stage; None until then) ───
    event_type: str | None = None      # clear-api `eventType` / type_level_2
    relevance: float | None = None     # 0-1 relevance gate
    glide_code: str | None = None      # PRIMARY disaster type

    # ── document envelope (C-1661: present only on a document segment) ────
    # A segment carries its parsed chunks + figure crops so the context branch
    # embeds them with no re-parse and the event branch has the images too;
    # ``segment_index`` is its position within the fanned-out document (the
    # document's own id stays ``external_id``, so the KB dedup key is still
    # ``<source>:<external_id>`` at document granularity).
    chunks: list[dict] = field(default_factory=list)
    images: list["ImageRef"] = field(default_factory=list)
    segment_index: int | None = None
    # The report's FULL page text (``[page N]``-marked) and its country iso3 —
    # report-level, carried identically on every segment of a document so the
    # context branch can drive the reused enrich (doc-level contextualization) and
    # datapoint extraction (6 domain calls over the whole report) without
    # re-reading the PDF. Empty / None for a routed signal (no document body).
    doc_text: str | None = None
    country_iso3: str | None = None
    # The report's publisher (from the connector) — carried so datapoint extraction
    # can resolve the figure/report source attribution, as the weekly path does.
    publisher_name: str | None = None
    publisher_homepage: str | None = None

    # A document segment classifies at intake (per chunk), so it carries its own
    # route; gate-routed sources leave these None and the router decides. See
    # ``pre_routed``.
    occurrence: bool | None = None
    analysis: bool | None = None

    # ── retained clear-api input (V0: the event branch's materialization) ─
    # Kept verbatim so `to_signal_input()` is byte-identical to pre-router
    # silver. Not part of the routing surface — the router reads the typed
    # fields above, never this.
    signal_input: dict = field(default_factory=dict)

    # Keys the typed fields above are projected from — everything else in a
    # `CreateSignalInput` (sourceId, the prefixed externalId, rawS3Key, …) is
    # clear-api framing the event branch owns and stays only in `signal_input`.
    @classmethod
    def from_signal_input(
        cls,
        signal_input: dict,
        *,
        external_id: str,
        source: str,
    ) -> "IntakeRecord":
        """Project a source's ``CreateSignalInput``-shaped dict onto the typed
        intake surface, retaining the dict verbatim for ``to_signal_input``.

        ``external_id`` is the row key (``source.external_id(record)``), which
        is intentionally *not* the ``<source>:``-prefixed ``externalId`` inside
        the dict — the prefixed id is clear-api framing and stays in
        ``signal_input``.

        If the dict carries a document segment's envelope (``_envelope`` — placed
        there by a document source's silver so the factory's DataFrames carry it
        whole), its chunks / images / route are decoded back onto the record and
        the key is stripped from the retained ``signal_input`` so it never reaches
        clear-api. A dict without that key (every signal source) is unchanged."""
        si = signal_input
        env = si.get(_ENVELOPE_KEY)
        chunks: list[dict] = []
        images: list[ImageRef] = []
        occurrence = analysis = None
        segment_index = None
        doc_text = None
        country_iso3 = None
        publisher_name = publisher_homepage = None
        if env:
            si = {k: v for k, v in si.items() if k != _ENVELOPE_KEY}
            chunks = list(env.get("chunks") or [])
            images = _decode_images(env.get("images") or [])
            occurrence = env.get("occurrence")
            analysis = env.get("analysis")
            segment_index = env.get("segment_index")
            doc_text = env.get("doc_text")
            country_iso3 = env.get("country_iso3")
            publisher_name = env.get("publisher_name")
            publisher_homepage = env.get("publisher_homepage")
        return cls(
            external_id=external_id,
            source=source,
            published_at=si.get("publishedAt"),
            title=si.get("title"),
            lead=si.get("description"),
            url=si.get("url"),
            raw_data=si.get("rawData"),
            lat=si.get("lat"),
            lng=si.get("lng"),
            geoparsed_data=si.get("geoparsedData"),
            location_id=si.get("locationId"),
            country_ids=si.get("countryIds") or [],
            severity=si.get("severity"),
            start_date=si.get("startDate"),
            start_date_accuracy=si.get("startDateAccuracy"),
            end_date=si.get("endDate"),
            end_date_accuracy=si.get("endDateAccuracy"),
            magnitude=si.get("magnitude"),
            magnitude_unit=si.get("magnitudeUnit"),
            actors=si.get("actors"),
            casualties=si.get("casualties"),
            chunks=chunks,
            images=images,
            occurrence=occurrence,
            analysis=analysis,
            segment_index=segment_index,
            doc_text=doc_text,
            country_iso3=country_iso3,
            publisher_name=publisher_name,
            publisher_homepage=publisher_homepage,
            signal_input=si,
        )

    @classmethod
    def from_segment(
        cls,
        segment: "Segment",
        *,
        source: str,
        external_id: str,
        segment_index: int,
        published_at: str | None = None,
        url: str | None = None,
        title: str | None = None,
        lead: str | None = None,
        country_ids: list[str] | None = None,
        doc_text: str | None = None,
        country_iso3: str | None = None,
        publisher_name: str | None = None,
        publisher_homepage: str | None = None,
    ) -> "IntakeRecord":
        """Build an intake record from one document :class:`~document.Segment`.

        The record **owns** the segment's envelope — its ``chunks`` and figure
        ``images`` travel on the record, so the context branch embeds them with
        no re-parse and the event branch has the images too. The segment is
        already labelled (per-chunk classifier), so its ``occurrence`` /
        ``analysis`` route is carried here rather than re-derived by the gate
        cascade (``pre_routed`` is True).

        ``external_id`` is the **document's** id, shared by all its segments, so
        the KB dedup key stays ``<source>:<external_id>`` at document
        granularity; ``segment_index`` disambiguates the segments within.
        ``lead`` defaults to the segment's text (its routable/readable summary);
        the authoritative payload is ``chunks``. ``signal_input`` is left empty —
        the event-branch materialization is slice 4."""
        return cls(
            external_id=external_id,
            source=source,
            published_at=published_at,
            title=title,
            lead=lead if lead is not None else segment.text,
            url=url,
            country_ids=country_ids or [],
            chunks=list(segment.chunks),
            images=list(segment.images),
            segment_index=segment_index,
            occurrence=segment.occurrence,
            analysis=segment.analysis,
            doc_text=doc_text,
            country_iso3=country_iso3,
            publisher_name=publisher_name,
            publisher_homepage=publisher_homepage,
        )

    @property
    def pre_routed(self) -> bool:
        """True when the record carries its own route (a document segment
        classified at intake), so the fork reads ``occurrence`` / ``analysis``
        instead of running the gate cascade."""
        return self.occurrence is not None or self.analysis is not None

    def envelope_payload(self) -> dict:
        """The document-segment envelope, serialized for the factory's
        ``signalInput`` dict (a document source's silver places it under
        ``_envelope``): chunks + images (as dicts) + the pre-decided route +
        segment index. The inverse of what :meth:`from_signal_input` decodes, so a
        record survives the silver → route → context DataFrames intact."""
        return {
            "chunks": [dict(c) for c in self.chunks],
            "images": [asdict(im) for im in self.images],
            "occurrence": self.occurrence,
            "analysis": self.analysis,
            "segment_index": self.segment_index,
            "doc_text": self.doc_text,
            "country_iso3": self.country_iso3,
            "publisher_name": self.publisher_name,
            "publisher_homepage": self.publisher_homepage,
        }

    def apply_envelope(self, payload: dict | None) -> None:
        """Restore a document segment's envelope from the factory's separate
        ``envelope`` column. The silver → route → context DataFrames carry the
        envelope OUTSIDE ``signalInput`` (it is stripped there so it never reaches
        clear-api on the event branch), so ``_route`` / ``_context`` call this
        after rebuilding the record from ``signalInput``. No-op for a signal row
        (``payload`` is ``None``)."""
        if not payload:
            return
        self.chunks = list(payload.get("chunks") or [])
        self.images = _decode_images(payload.get("images") or [])
        self.occurrence = payload.get("occurrence")
        self.analysis = payload.get("analysis")
        self.segment_index = payload.get("segment_index")
        self.doc_text = payload.get("doc_text")
        self.country_iso3 = payload.get("country_iso3")
        self.publisher_name = payload.get("publisher_name")
        self.publisher_homepage = payload.get("publisher_homepage")

    def to_signal_input(self) -> dict:
        """The clear-api ``CreateSignalInput`` the event branch materializes.

        V0: the retained source dict, unchanged — so the event path is
        byte-for-byte identical to pre-router silver. A document segment has no
        retained dict (``signal_input`` is empty) — building one from the segment
        is slice 4."""
        return self.signal_input

    def media_keys(self) -> list[str]:
        seen: set[str] = set()
        keys: list[str] = []
        for image in self.images:
            if image.s3_key not in seen:
                seen.add(image.s3_key)
                keys.append(image.s3_key)
        return keys[:MAX_MEDIA_PER_SIGNAL]

    @property
    def event_span(self) -> tuple[str | None, str | None]:
        """The (start, end) the item covers. Its *shape* — bounded vs
        open-ended — is the router's occurrence/analysis cue (§4.2); its
        recency is not a routing input."""
        return (self.start_date, self.end_date)

    def routing_surface(self) -> dict:
        """The bounded surface the router classifies on (§3/§4) — title, lead,
        metadata and the extraction — never the full document. Deliberately
        excludes the retained ``signal_input``."""
        return {
            "external_id": self.external_id,
            "source": self.source,
            "title": self.title,
            "lead": self.lead,
            "published_at": self.published_at,
            "event_start": self.start_date,
            "event_end": self.end_date,
            "event_type": self.event_type,
            "severity": self.severity,
            "relevance": self.relevance,
            "glide_code": self.glide_code,
        }


def to_signal_input(record: IntakeRecord) -> dict:
    """Module-level adapter seam the event branch calls to turn a routed
    intake record into the clear-api input it materializes. Mirrors
    :meth:`IntakeRecord.to_signal_input` so call sites can import a function
    rather than reach for a method."""
    return record.to_signal_input()


def with_signal_media(signal_input: dict, record: IntakeRecord) -> dict:
    if record.occurrence is not True:
        return signal_input
    media = record.media_keys()
    if media and not signal_input.get("media"):
        signal_input["media"] = media
    return signal_input
