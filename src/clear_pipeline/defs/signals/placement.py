"""The location of a signal: one function for every source (D-0282, D-0276).

``place_signal`` is the only function that selects where a signal goes. The
input selects the path, not the source:

- **With source coordinates** (Dataminr, ACLED, GDACS, ...): the model lists
  the places the text names (``named_places``); the area is the one that holds
  the coordinates (D-0290). Each name is looked up, and the coordinates are
  evidence for which match to keep (see ``_place_at_source``).
- **Without source coordinates** (sudan-war-x, darfur24, a country-only alert):
  the location prompt chooses the area, as the locator of today does
  (``locate_in_country``).

Every lookup runs as a plan first. Points are created only at the end, for
the places that were kept, unless the caller asked for a plan
(``plan=True``), in which case nothing is written at all.

Terms (clear-pipeline ``CONTEXT.md``): Placement, Named places, Candidate,
Primary location, Other sites, District record.
"""

from __future__ import annotations

import logging
import math
import re
from dataclasses import dataclass, field, replace

import httpx

from clear_pipeline.defs.signals.area_points import area_of_point, is_area_name
from clear_pipeline.defs.signals.spelling import spellings_agree
from clear_pipeline.providers import clear_api, geoparser, location
from clear_pipeline.signals.config import placement_flow_countries
from clear_pipeline.providers.location import (
    ChallengeProposal,
    GeocodeMiss,
    OtherSite,
    PlacedBy,
    Placement,
    PlannedLandmark,
)

logger = logging.getLogger(__name__)

#: Failures that say nothing about the signal: the model or clear-api is down.
_OUTAGES = (
    location.LLMUnavailableError,
    location.LocationsUnavailableError,
    clear_api.ClearApiError,
    clear_api.GraphQLErrors,
    httpx.HTTPError,
)

#: How many named places one signal looks up, as the locator of today does.
MAX_NAMED_PLACES = 1 + location.MAX_OTHER_PLACE_NAMES


@dataclass(frozen=True)
class SourceArea:
    """The admin areas that hold the source's coordinates."""

    district_id: str | None
    state_id: str | None
    country_id: str | None


@dataclass
class Candidate:
    """One possible location for a signal: a point (or a place alias) found
    for a name the text gives, with the evidence for it."""

    name: str
    lat: float
    lng: float
    kind: str
    #: A place alias: already a CLEAR location.
    location_id: str | None = None
    #: The state that holds the place.
    state_id: str | None = None
    #: The gazetteer had the name with the same spelling.
    exact: bool = False
    #: Distance from the source's coordinates, in km.
    km: float | None = None
    #: A district record (GeoNames class A): its point is the centre of a
    #: district, not a place. The district, never a point (D-0288).
    district_record: bool = False
    #: The CLEAR district of a district record, when clear-api has one there.
    district_id: str | None = None
    #: The name the gazetteer has for the match ("Al Kurmuk" for the post's "Kurmuk").
    hit_name: str | None = None


@dataclass
class _Lookups:
    """What the lookups of one signal found, before the selection."""

    candidates: list[Candidate] = field(default_factory=list)
    misses: list[GeocodeMiss] = field(default_factory=list)
    names: list[str] = field(default_factory=list)


def place_signal(
    title: str | None,
    description: str | None,
    country: str,
    *,
    country_code: str | None = None,
    source_point: tuple[float, float] | None = None,
    source_location_id: str | None = None,
    source_name: str | None = None,
    plan: bool = False,
) -> Placement:
    """Where to place a signal, as a :class:`Placement`.

    ``source_point`` is ``(lat, lng)`` from the source, and
    ``source_location_id`` the CLEAR location the signal already has for it
    (the level-4 point ``createSignal`` made). A Placement that keeps the
    source's coordinates (``PlacedBy.SOURCE_KEPT``) returns that id.

    ``source_name`` is the source's own label for its point (Dataminr's
    "South Kordofan, Sudan"): a label that names a whole area makes the point
    an area point, like a listed one.

    ``plan=True`` writes nothing: a point that would be created comes back as
    a ``planned_landmark``.
    """
    if source_point is not None and country_code and (
        area_of_point(*source_point) or is_area_name(source_name, country_code)
    ):
        return _place_at_area_point(
            title, description, country, country_code=country_code,
            source_point=source_point, source_location_id=source_location_id, plan=plan,
        )
    if source_point is None or not country_code:
        placement = _place_from_text(title, description, country, country_code=country_code)
        if plan:
            return placement
        return _materialise(placement, fallback=(placement.area_id, PlacedBy.AREA_CHOSEN))
    try:
        placement = _place_at_source(
            title, description, country, country_code=country_code,
            source_point=source_point, source_location_id=source_location_id,
        )
    except _OUTAGES as exc:
        # The model or clear-api is down: a signal with coordinates drains at
        # them without delay (D-0263). A text-only signal is held instead.
        logger.warning("[place] reading the text failed (%s): keeping the source's coordinates", exc)
        return Placement(location_id=source_location_id, placed_by=PlacedBy.SOURCE_KEPT)
    if plan:
        return placement
    return _materialise(placement, fallback=(source_location_id, PlacedBy.SOURCE_KEPT))


def _place_at_area_point(
    title: str | None,
    description: str | None,
    country: str,
    *,
    country_code: str,
    source_point: tuple[float, float],
    source_location_id: str | None,
    plan: bool,
) -> Placement:
    """A source point that stands for a whole area (#1710) is no point: the
    text decides, as for a text-only signal. When the text gives no place, the
    signal goes to the state that holds the point, not to the point."""
    lat, lng = source_point
    logger.info("[place] source point %s,%s is %s, not a place: reading the text",
                lat, lng, area_of_point(lat, lng) or "a whole area by its name")
    state_id = None
    try:
        state_id = _state_at(lat, lng)
        placement = _place_from_text(title, description, country, country_code=country_code)
    except _OUTAGES as exc:
        # As for any source point (D-0263): drain now, but at the area, not the pin.
        logger.warning("[place] reading the text failed (%s): keeping the area of the source point", exc)
        if state_id is None:
            try:
                state_id = _state_at(lat, lng)
            except _OUTAGES:
                state_id = None
        if state_id:
            return Placement(location_id=state_id, placed_by=PlacedBy.AREA_CHOSEN, area_id=state_id)
        return Placement(location_id=source_location_id, placed_by=PlacedBy.SOURCE_KEPT)
    if state_id and placement.placed_by in (PlacedBy.COUNTRY, PlacedBy.NONE):
        placement = replace(placement, location_id=state_id, placed_by=PlacedBy.AREA_CHOSEN, area_id=state_id)
    if plan:
        return placement
    return _materialise(placement, fallback=(placement.area_id or state_id, PlacedBy.AREA_CHOSEN))


def _state_at(lat: float, lng: float) -> str | None:
    """The CLEAR state (level 1) that holds a point, or None."""
    placed = clear_api.location_placement(lat, lng) or {}
    if placed.get("level") == 1:
        return placed.get("id")
    return _state_of(placed.get("id")) if placed.get("id") else None


# ── The drain ────────────────────────────────────────────────────────────────


def source_point(created: dict) -> tuple[float, float, str] | None:
    """``(lat, lng, location id)`` of a drained signal's source coordinates:
    its level-4 general location (the point ``createSignal`` made from the
    source's coordinates). None for a signal without one."""
    loc = created.get("generalLocation") or {}
    geometry = loc.get("geometry") or {}
    if loc.get("level") != 4 or geometry.get("type") != "Point":
        return None
    try:
        lng, lat = (float(v) for v in geometry["coordinates"][:2])
    except (KeyError, TypeError, ValueError):
        return None
    return lat, lng, loc["id"]


def flow_source_point(created: dict) -> tuple[float, float, str] | None:
    """The source point of a signal that the one flow places with it (its
    country is in the setting, and no person decided its location), else
    None."""
    point = source_point(created)
    if point is None or created.get("locationCorrectedAt"):
        return None
    code = geoparser.country_from_coords(point[0], point[1])
    return point if code and code in placement_flow_countries() else None


def place_drained_signal(
    created: dict, title: str | None, text: str | None, *, source_name: str | None = None, plan: bool = False,
) -> Placement | None:
    """The Placement of a drained signal with source coordinates in a country
    of ``placement_flow_country_codes``, or None when the one flow does not
    apply to it: the setting does not name its country, it has no source
    point, or a person decided its location (clear-api ADR-0024)."""
    if created.get("locationCorrectedAt"):
        return None
    point = source_point(created)
    if point is None:
        if not placement_flow_countries():
            return None
        current = (created.get("generalLocation") or {}).get("id")
        try:
            alert = country_only(created)
            if alert is None:
                return None
            country, code = alert
            # No coordinates, only the country: the text-only path.
            return place_signal(title, text, country, country_code=code, plan=plan)
        except _OUTAGES as exc:
            # Not held, unlike a push feed's post: it drains at its country,
            # as before the flow, so it never blocks the queue that signals
            # with coordinates drain through while the model is down.
            logger.warning("[place] country-only alert %s stays at its country (%s)", created.get("id"), exc)
            return Placement(location_id=current, placed_by=PlacedBy.COUNTRY, area_id=current)
    lat, lng, location_id = point
    country_code = geoparser.country_from_coords(lat, lng)
    if not country_code or country_code not in placement_flow_countries():
        return None
    try:
        country = _country_name(created.get("generalLocation") or {})
    except _OUTAGES as exc:
        # clear-api cannot list the countries: drain at the source point (D-0263).
        logger.warning("[place] locations unavailable (%s): keeping the source's coordinates", exc)
        return Placement(location_id=location_id, placed_by=PlacedBy.SOURCE_KEPT)
    if not country:
        return None
    return place_signal(title, text, country, country_code=country_code,
                        source_point=(lat, lng), source_location_id=location_id,
                        source_name=source_name, plan=plan)


def locate_from_text(
    title: str | None, text: str | None, country: str, *, country_code: str | None = None, plan: bool = False,
) -> Placement:
    """The location of a signal that arrives with no coordinates, for a
    locating connector (sudan-war-x, darfur24, INSO, IOM DTM): ``place_signal``
    for a country of ``placement_flow_country_codes``, else the locator of
    today. One entry point, so a connector holds no rule."""
    if country_code and country_code.lower() in placement_flow_countries():
        return place_signal(title, text, country, country_code=country_code.lower(), plan=plan)
    return location.locate_in_country(title, text, country, country_code=country_code, plan=plan)


def country_only(created: dict) -> tuple[str, str] | None:
    """``(country name, ISO2)`` of a drained signal placed at a country of the
    setting only (a country-only alert from a source with coordinates), which
    takes the text-only path. None otherwise."""
    loc = created.get("generalLocation") or {}
    if created.get("locationCorrectedAt") or loc.get("level") != 0 or not loc.get("id"):
        return None
    shape = location._area_shape(loc["id"])
    if shape is None:
        return None
    point = shape.representative_point()
    code = geoparser.country_from_coords(point.y, point.x)
    if not code or code not in placement_flow_countries():
        return None
    return loc.get("name") or "", code


def _country_name(loc: dict) -> str | None:
    """The name of the country (level 0) that holds a location."""
    names = {x["id"]: x.get("name") for x in location._get_locations() if x.get("level") == 0}
    for loc_id in [loc.get("id"), *(loc.get("ancestorIds") or [])]:
        if loc_id in names:
            return names[loc_id]
    return None


# ── With source coordinates ──────────────────────────────────────────────────


def _place_at_source(
    title: str | None,
    description: str | None,
    country: str,
    *,
    country_code: str,
    source_point: tuple[float, float],
    source_location_id: str | None,
) -> Placement:
    lat, lng = source_point
    area = _source_area(lat, lng)
    text = _whole_text(title, description)
    spelled = _names_the_text_gives(location.named_places(title, description, country), text)
    spelled = _qualify_facilities(spelled[:MAX_NAMED_PLACES], text=text)
    names = [name for name, _ in spelled]
    found = _Lookups(names=names)
    unplaced: list[str] = []
    arabic_of: dict[int, str | None] = {}
    for name, arabic in spelled:
        trace = geoparser.GeocodeTrace()
        candidate = (
            _exact_in_state(name, arabic, area, country_code)
            or _in_district(name, arabic, area, country_code, trace)
            or _exact_elsewhere(name, arabic, area, country_code)
        )
        if candidate is None:
            unplaced.append(name)
            miss = _miss(name, arabic, area, country_code, trace)
            if miss is not None:
                found.misses.append(miss)
            continue
        candidate.km = _km((lat, lng), (candidate.lat, candidate.lng))
        found.candidates.append(candidate)
        arabic_of[id(candidate)] = arabic

    kept = Placement(
        location_id=source_location_id, placed_by=PlacedBy.SOURCE_KEPT,
        area_id=area.district_id or area.state_id, names_in_text=tuple(names),
        misses=tuple(found.misses),
    )
    # A district record is coarser than the source's coordinates: it never
    # moves the signal, and in another state it is still worth a challenge
    # (D-0264). A place is finer, and competes below.
    in_state = [c for c in found.candidates if c.state_id == area.state_id and not c.district_record]
    # A town with its district's name, in the district of the source's
    # coordinates but not at them, is that district named as context when the
    # text also names a place no lookup found ("Battles in Bleng", Al Kurmuk),
    # or marks the name as a locality. It is then no finer than the source's
    # coordinates, as a district record is not (#1718).
    in_state = [
        c for c in in_state
        if not (
            area.district_id and c.km is not None and c.km > DISTRICT_TOWN_NEAR_KM
            and (unplaced or marked_as_district(c.name, arabic_of.get(id(c)), text))
            and _district_named_by(c.name, c.hit_name, c.lat, c.lng) == area.district_id
        )
    ]
    elsewhere = [c for c in found.candidates if c.state_id != area.state_id]
    if not in_state:
        if not elsewhere:
            return kept
        # A different state is a different district, and grouping keys on the
        # district: the signal stays at the source's coordinates and a person
        # decides whether the text place is right (D-0283).
        first = elsewhere[0]
        return replace(kept, selected_name=first.name,
                       challenge=ChallengeProposal(lat=first.lat, lng=first.lng, name=first.name))
    # Several places: the one nearest to the source's coordinates is the
    # primary location (D-0286); the others in the state are other sites. A
    # place in another state stays out: it disagrees with the source, and
    # only a person can settle that.
    primary = min(in_state, key=lambda c: c.km if c.km is not None else math.inf)
    # A place written as a locality is its district: no pin on its town as an
    # other site either (#1718).
    others = [
        c for c in in_state
        if c is not primary and not (
            marked_as_district(c.name, arabic_of.get(id(c)), text)
            and _district_named_by(c.name, c.hit_name, c.lat, c.lng)
        )
    ]
    return replace(kept, **_as_location(primary), area_id=area.state_id, resolved_name=primary.name,
                   selected_name=primary.name, other_sites=_other_sites(primary, others))


def _source_area(lat: float, lng: float) -> SourceArea:
    """The district and state that hold the source's coordinates."""
    placed = clear_api.location_placement(lat, lng) or {}
    chain = [placed.get("id"), *(placed.get("ancestorIds") or [])] if placed.get("id") else []
    levels = _levels()
    by_level: dict[int, str] = {}
    for loc_id in chain:
        level = levels.get(loc_id)
        if level is not None and level not in by_level:
            by_level[level] = loc_id
    return SourceArea(district_id=by_level.get(2), state_id=by_level.get(1), country_id=by_level.get(0))


def _levels() -> dict[str, int]:
    return {loc["id"]: loc["level"] for loc in location._get_locations() if loc.get("id")}


def _exact_match(name: str, arabic: str | None, country_code: str, within_location_id: str):
    """The gazetteer's exact match inside one location: the post's Arabic
    spelling first (GeoNames' Arabic names, an Arabic place alias), then the
    English spelling."""
    hit = None
    if arabic:
        hit = geoparser.exact_gazetteer_match(
            name, country_code, arabic_name=arabic, within_location_id=within_location_id)
    return hit or geoparser.exact_gazetteer_match(name, country_code, within_location_id=within_location_id)


def _exact_in_state(name: str, arabic: str | None, area: SourceArea, country_code: str) -> Candidate | None:
    """The gazetteer's exact match for the name inside the source's state."""
    if not area.state_id:
        return None
    hit = _exact_match(name, arabic, country_code, area.state_id)
    if hit is None:
        return None
    # A country-wide place alias comes back whatever the area asked about:
    # check its point. One in another state goes the challenge way instead.
    shape = location._area_shape(area.state_id)
    from shapely.geometry import Point

    if shape is None or not shape.contains(Point(hit.lng, hit.lat)):
        return None
    return _mark_district_record(Candidate(
        name=name, lat=hit.lat, lng=hit.lng, kind=hit.kind, location_id=hit.location_id,
        state_id=area.state_id, exact=True,
    ), hit.raw)


def _in_district(name: str, arabic: str | None, area: SourceArea, country_code: str, trace) -> Candidate | None:
    """Any match for the name inside the source's district: a fuzzy gazetteer
    match, a place alias, or LocationIQ for a facility. A fuzzy match counts
    only here (D-0285): its score does not tell a wrong place from another
    spelling, the district of the source's coordinates does."""
    shape = location._area_shape(area.district_id) if area.district_id else None
    if shape is None:
        return None
    from shapely.geometry import Point

    hit = geoparser.geocode_place_name(
        name, expected_country_codes={country_code.lower()},
        accept=lambda lat, lng: shape.contains(Point(lng, lat)),
        arabic_name=arabic, within_location_id=area.district_id, trace=trace,
    )
    if hit is None:
        return None
    raw = hit.raw if isinstance(hit.raw, dict) else {}
    return _mark_district_record(Candidate(
        name=name, lat=hit.lat, lng=hit.lng, kind=hit.kind, location_id=hit.location_id,
        state_id=area.state_id, exact=bool(raw.get("exact")),
    ), raw)


_DISTRICT_RECORD_CODES = frozenset({"ADM2", "ADM2H", "ADM3", "ADM3H"})


def is_district_record(hit: dict | None) -> bool:
    """A GeoNames record for an admin area below the state (class A, ADM2 or
    ADM3). Its point is the centre of that area. A place alias is not one."""
    if not isinstance(hit, dict) or hit.get("source") == "ALIAS":
        return False
    return (hit.get("featureClass") or "").upper() == "A" and (
        (hit.get("featureCode") or "").upper() in _DISTRICT_RECORD_CODES
    )


def _mark_district_record(candidate: Candidate, hit: dict | None) -> Candidate:
    """Mark a district record. It stays one when clear-api has no district at
    its point: missing coverage must not turn the centre of a district into a
    town."""
    if isinstance(hit, dict):
        candidate.hit_name = hit.get("name")
    if is_district_record(hit):
        candidate.district_record = True
        placed = clear_api.location_placement(candidate.lat, candidate.lng) or {}
        if placed.get("level") == 2:
            candidate.district_id = placed["id"]
    return candidate


def _miss(name: str, arabic: str | None, area: SourceArea, country_code: str, trace) -> GeocodeMiss | None:
    """The unresolved place name for Inbox -> Places, as the locator records
    one (``_coord_miss_reason``): none for an outage or an area's own name."""
    reason = location._coord_miss_reason(name, arabic, country_code, trace)
    if reason is None:
        return None
    return GeocodeMiss(name, arabic, country_code.upper(), area.state_id or area.country_id or "", reason)


def _exact_elsewhere(name: str, arabic: str | None, area: SourceArea, country_code: str) -> Candidate | None:
    """The gazetteer's exact match for the name anywhere in the country, with
    the state that holds it. Asked when the source's state has no match: a hit
    here is in another state."""
    if not area.country_id:
        return None
    hit = _exact_match(name, arabic, country_code, area.country_id)
    if hit is None:
        return None
    return _mark_district_record(Candidate(
        name=name, lat=hit.lat, lng=hit.lng, kind=hit.kind, location_id=hit.location_id,
        state_id=_source_area(hit.lat, hit.lng).state_id, exact=True,
    ), hit.raw)


# ── Without source coordinates ───────────────────────────────────────────────


def _place_from_text(
    title: str | None, description: str | None, country: str, *, country_code: str | None,
) -> Placement:
    """The text-only path: the locator of today (``locate_in_country``), run
    as a plan, then the rules it does not apply."""
    placed = location.locate_in_country(title, description, country, country_code=country_code, plan=True)
    if not country_code:
        return placed
    text = _whole_text(title, description)
    if placed.placed_by in (PlacedBy.POINT, PlacedBy.ALIAS) and not name_in_text(placed.resolved_name or "", text):
        # The text does not give the name the point is for: keep the area.
        logger.info("[place] %r is not in the text: keeping the area", placed.resolved_name)
        placed = replace(placed, location_id=placed.area_id, placed_by=PlacedBy.AREA_CHOSEN,
                         planned_landmark=None, resolved_name=None)
    if placed.placed_by is PlacedBy.POINT and is_area_name(placed.resolved_name, country_code):
        # "#كردفان": a region is three states, not a place a point can stand for.
        logger.info("[place] %r is a whole area, not a place: keeping the area", placed.resolved_name)
        placed = replace(placed, location_id=placed.area_id, placed_by=PlacedBy.AREA_CHOSEN,
                         planned_landmark=None, resolved_name=None)
    arabic = None
    if placed.placed_by in (PlacedBy.POINT, PlacedBy.ALIAS):
        arabic = location.arabic_spelling(text, placed.resolved_name or "")
    if placed.placed_by is PlacedBy.POINT and arabic and not spellings_agree(placed.resolved_name or "", arabic):
        # The post's كيكل (a commander) came back as "Keilak", a real town
        # whose name it is not. A place alias is a person's answer: kept.
        logger.info("[place] %r is not a spelling of the post's %r: keeping the area", placed.resolved_name, arabic)
        placed = replace(placed, location_id=placed.area_id, placed_by=PlacedBy.AREA_CHOSEN,
                         planned_landmark=None, resolved_name=None)
    if placed.placed_by in (PlacedBy.POINT, PlacedBy.ALIAS) and only_a_landmark(
        placed.resolved_name or "", arabic, text,
    ):
        # "A village 40 km from Nyala": the point would sit on the landmark (#1711).
        logger.info("[place] %r is only a landmark in the text: keeping the area", placed.resolved_name)
        placed = replace(placed, location_id=placed.area_id, placed_by=PlacedBy.AREA_CHOSEN,
                         planned_landmark=None, resolved_name=None)
    if placed.planned_landmark is not None:
        placed = _district_not_point(placed, country_code)
    town = None
    if placed.placed_by in (PlacedBy.POINT, PlacedBy.ALIAS):
        before = placed
        placed = _locality_not_its_town(placed, country_code, text)
        if placed is not before:
            # The town the district stands for is not an other site of it.
            town = before.location_id if before.planned_landmark is None else (
                round(before.planned_landmark.lat, 5), round(before.planned_landmark.lng, 5))
    placed = _with_other_sites_from_text(placed, title, description, country, country_code, text, not_a_site=town)
    return _first_site_over_a_state(placed, country, country_code)


def _first_site_over_a_state(placed: Placement, country: str, country_code: str) -> Placement:
    """A text-only signal left at its state takes the first other site as its
    location: a place the text names, found inside that state. This is the
    locator's own rule ("the first name that geocodes inside the state places
    the signal"); the named-places call of the sites step can find a place
    that the locator's call missed (Kutum, Al Salam camp, Al Amarat square on
    dev, 29 Nov 2026). A district is never a site (#1718, D-0288), so the
    location is a town, a camp or a landmark the text gives.

    Not for a displacement report: the locator pins it to the origin, and a
    site in the same state can be where people fled to. Not for a site that
    is a state's own name ("حدود القضارف", the borders of Gedaref state): the
    state's capital shares it, and its point would be false precision."""
    if placed.placed_by is not PlacedBy.AREA_CHOSEN or not placed.other_sites:
        return placed
    if placed.location_type == "displacement" or _levels().get(placed.location_id or "") != 1:
        return placed
    # A state's own name is skipped, not the end: a camp or a town after it
    # is still the place the text gives (Greptile, PR #263).
    first = next((s for s in placed.other_sites if not _names_a_state(s.name, country, country_code)), None)
    if first is None:
        return placed
    rest = [s for s in placed.other_sites if s is not first]
    logger.info("[place] %r is a place inside the state: it is the location", first.name)
    if first.location_id:
        return replace(placed, location_id=first.location_id, placed_by=PlacedBy.ALIAS,
                       resolved_name=first.name, planned_landmark=None, other_sites=tuple(rest))
    return replace(placed, location_id=f"{location.PLANNED_POINT_PREFIX}{_slug(first.name)}",
                   placed_by=PlacedBy.POINT, resolved_name=first.name,
                   planned_landmark=first.planned_landmark, other_sites=tuple(rest))


def _names_a_state(name: str, country: str, country_code: str) -> bool:
    """Whether a name is the country's or a state's own name: in Latin script
    by its spelling, in Arabic by the Latin name of the gazetteer's exact
    match for it. True when the lookup fails: the state is the safe side."""
    if location._names_country_or_state(name, country):
        return True
    if geoparser.latin_name_key(name):
        return False
    try:
        hit = clear_api.resolve_gazetteer_location(name, country_code=country_code.upper()) or {}
    except Exception as exc:  # noqa: BLE001 — an unanswered lookup keeps the state
        logger.info("[place] state-name check for %r failed: %s", name, exc)
        return True
    return bool(hit.get("exact")) and location._names_country_or_state(hit.get("name") or "", country)


def _with_other_sites_from_text(
    placed: Placement, title: str | None, description: str | None, country: str, country_code: str, text: str,
    *, not_a_site: str | tuple[float, float] | None = None,
) -> Placement:
    """The named-places prompt runs for each text-only signal (D-0290): each
    other place the text gives, inside the state of the location, is an other
    site; one no lookup places is a miss. Nothing is looked up when the
    location is the country: there is no area to check a name against."""
    state_id = _state_of(placed.area_id or placed.location_id)
    shape = location._area_shape(state_id) if state_id else None
    if shape is None:
        return placed
    from shapely.geometry import Point

    taken = {(placed.resolved_name or "").casefold()}
    spelled = _names_the_text_gives(
        [n for n in location.named_places(title, description, country) if n.casefold() not in taken], text,
    )[: location.MAX_OTHER_PLACE_NAMES]
    # A facility word ("airport" / المطار) is a translation, not a spelling:
    # the spelling check below skips it once it took its town ("Nyala
    # Airport"). A word left bare stays checked: no town ties it to the post.
    bare = [name for name, _ in spelled]
    spelled = _qualify_facilities(spelled, town=placed.resolved_name, text=text)
    facilities = {i for i, (name, _) in enumerate(spelled) if _is_bare_facility(bare[i]) and name != bare[i]}
    names = [name for name, _ in spelled]
    area = SourceArea(district_id=None, state_id=state_id, country_id=None)
    sites, misses = [], list(placed.misses)
    seen = {placed.location_id, not_a_site}
    if placed.planned_landmark is not None:
        seen.add((round(placed.planned_landmark.lat, 5), round(placed.planned_landmark.lng, 5)))
    known_misses = {m.name.casefold() for m in misses}
    for i, (name, arabic) in enumerate(spelled):
        trace = geoparser.GeocodeTrace()
        hit = geoparser.geocode_place_name(
            name, expected_country_codes={country_code.lower()},
            accept=lambda lat, lng: shape.contains(Point(lng, lat)),
            arabic_name=arabic, within_location_id=state_id, trace=trace,
        )
        if hit is None:
            miss = _miss(name, arabic, area, country_code, trace)
            if miss is not None and name.casefold() not in known_misses:
                misses.append(miss)
            continue
        if not hit.location_id and (
            is_area_name(name, country_code)
            or (arabic and i not in facilities and not spellings_agree(name, arabic))
        ):
            # The same rules as for the location: a region, or a name the post
            # does not spell, is no site. A place alias is a person's answer.
            continue
        if not hit.location_id and location._may_share_an_areas_name(hit) and geoparser.gazetteer_names_area(
            name, country_code, arabic_name=arabic,
        ):
            # The locator's rule (`resolve_and_promote`): "Jabal Marrah" inside
            # a state finds a peak or a village, but the name is the range's.
            # Not a site, so never the location either.
            continue
        raw = hit.raw if isinstance(hit.raw, dict) else {}
        if is_district_record(raw):
            continue
        if marked_as_district(name, arabic, text) and _district_named_by(name, raw.get("name"), hit.lat, hit.lng):
            # "... and Nyala locality": the district, so no pin on its town (#1718).
            continue
        key = hit.location_id or (round(hit.lat, 5), round(hit.lng, 5))
        if key in seen:
            continue
        seen.add(key)
        if hit.location_id:
            sites.append(OtherSite(name=name, location_id=hit.location_id))
        else:
            sites.append(OtherSite(name=name, planned_landmark=PlannedLandmark(
                name=name, lat=hit.lat, lng=hit.lng, kind=hit.kind, area_id=state_id)))
    return replace(placed, other_sites=tuple(sites), misses=tuple(misses),
                   names_in_text=tuple(dict.fromkeys([*placed.names_in_text, *names])))


def _state_of(location_id: str | None) -> str | None:
    """The state (level 1) that is or holds a location, from the locations
    clear-api serves. None for the country, or an unknown id."""
    parents = {loc["id"]: (loc.get("parent") or {}).get("id") for loc in location._get_locations() if loc.get("id")}
    levels = _levels()
    seen = 0
    while location_id and seen < 8:
        if levels.get(location_id) == 1:
            return location_id
        location_id, seen = parents.get(location_id), seen + 1
    return None


def _district_not_point(placed: Placement, country_code: str) -> Placement:
    """A point the locator planned from a district record becomes that
    district, with no point (D-0288): the record's point is the centre of the
    district, not the town the text names."""
    landmark = placed.planned_landmark
    try:
        hit = clear_api.resolve_gazetteer_location(
            placed.resolved_name or landmark.name, country_code=country_code.upper(),
            within_location_id=landmark.area_id,
        )
    except Exception as exc:  # noqa: BLE001 — the point stands when the check cannot run
        logger.info("[place] district-record check for %r failed: %s", landmark.name, exc)
        return placed
    same_point = hit and abs(float(hit["latitude"]) - landmark.lat) < 1e-6 and (
        abs(float(hit["longitude"]) - landmark.lng) < 1e-6
    )
    if not (same_point and is_district_record(hit)):
        return placed
    district = clear_api.location_placement(landmark.lat, landmark.lng) or {}
    if district.get("level") == 2:
        return replace(placed, location_id=district["id"], placed_by=PlacedBy.DISTRICT_KEPT,
                       area_id=district["id"], planned_landmark=None)
    # No CLEAR district there: keep the area the locator chose, not a point at
    # the centre of a district.
    return replace(placed, location_id=placed.area_id, placed_by=PlacedBy.AREA_CHOSEN,
                   planned_landmark=None, resolved_name=None)


# ── A district's town ────────────────────────────────────────────────────────

#: A district's town this near to the source's coordinates is the place the
#: source means, whatever else the text names. A town's point is its centre:
#: 10 km covers a city (the Nyala test signal's source is 6 km from Nyala's
#: point), and the context cases measured for #1718 were 18 to 80 km away.
DISTRICT_TOWN_NEAR_KM = 10.0


def _district_named_by(name: str, hit_name: str | None, lat: float, lng: float) -> str | None:
    """The id of the district that holds a point, when the place there carries
    that district's name (Al Kurmuk town in Al Kurmuk district): the post's
    spelling or the gazetteer's own, compared as ``latin_name_key`` does.
    None for any other place."""
    district = clear_api.location_placement(lat, lng) or {}
    if district.get("level") != 2:
        return None
    key = geoparser.latin_name_key(location._district_core_name(district.get("name") or ""))
    if key and key in {geoparser.latin_name_key(n) for n in (name, hit_name) if n}:
        return district.get("id")
    return None


#: A word right after a Latin name that says it means the district.
_DISTRICT_AFTER = re.compile(r"[\s,]*(?:locality|district|county)\b", re.IGNORECASE)
#: Words just before a name that say it means the district: "locality of",
#: "محلية", "محافظة" (with a joined preposition: "بمحلية", "ومحلية").
_DISTRICT_BEFORE = re.compile(
    r"(?:\b(?:locality|district|county)\s+of\s+(?:the\s+)?|(?:محلية|محافظة)\s+)"
    r"(?:(?:al|el|ad|ed|an|en|ar|er|as|es|ash|esh|at|et)[- ])?$",
    re.IGNORECASE,
)


#: Words that say a name means the town: after a Latin name, before any name.
_TOWN_AFTER = re.compile(r"[\s,]*(?:town|city|village)\b", re.IGNORECASE)
_TOWN_BEFORE = re.compile(
    r"(?:\b(?:town|city|village)\s+of\s+(?:the\s+)?|(?:مدينة|بلدة|قرية)\s+)"
    r"(?:(?:al|el|ad|ed|an|en|ar|er|as|es|ash|esh|at|et)[- ])?$",
    re.IGNORECASE,
)


def marked_as_district(name: str, arabic: str | None, text: str) -> bool:
    """Whether the text writes the name with a word that says it means the
    district ("Geisan Locality", "locality of Geisan", "محلية الخوي"), and
    nowhere with a word that says it means the town ("Geisan town", "بلدة
    أبو زبد"): a post that writes both is about the town too. False for a
    bare name."""
    district = town = False
    for start, end in _mention_spans(name, text):
        after, before = text[end:end + 20], text[max(0, start - 40):start]
        district = district or bool(_DISTRICT_AFTER.match(after) or _DISTRICT_BEFORE.search(before))
        town = town or bool(_TOWN_AFTER.match(after) or _TOWN_BEFORE.search(before))
    if arabic:
        for m in re.finditer(re.escape(arabic), text):
            before = text[max(0, m.start() - 20):m.start()]
            district = district or bool(_DISTRICT_BEFORE.search(before))
            town = town or bool(_TOWN_BEFORE.search(before))
    return district and not town


def _locality_not_its_town(placed: Placement, country_code: str, text: str) -> Placement:
    """A point on a district's town becomes the district, with no point, when
    the text marks the name as a locality: "arrests in Beliel locality" is
    about the district, and a pin on the town would be false precision
    (#1718). The point stands when the check cannot run."""
    name = placed.resolved_name or ""
    arabic = name if re.search(r"[\u0621-\u064A]", name) else location.arabic_spelling(text, name)
    if not marked_as_district(name, arabic, text):
        return placed
    try:
        if placed.planned_landmark is not None:
            lat, lng, hit_name = placed.planned_landmark.lat, placed.planned_landmark.lng, None
        else:
            hit = clear_api.resolve_gazetteer_location(
                arabic or name, country_code=country_code.upper(), within_location_id=placed.area_id,
            ) or {}
            if hit.get("locationId") != placed.location_id:
                return placed
            lat, lng, hit_name = float(hit["latitude"]), float(hit["longitude"]), hit.get("name")
        district_id = _district_named_by(name, hit_name, lat, lng)
    except Exception as exc:  # noqa: BLE001 — the point stands when the check cannot run
        logger.info("[place] locality check for %r failed: %s", name, exc)
        return placed
    if district_id is None:
        return placed
    logger.info("[place] %r is written as a locality: keeping the district, not its town", name)
    return replace(placed, location_id=district_id, placed_by=PlacedBy.DISTRICT_KEPT,
                   area_id=district_id, planned_landmark=None)


# ── Shared ───────────────────────────────────────────────────────────────────


def _as_location(candidate: Candidate) -> dict:
    """The Placement fields for a candidate kept as the primary location."""
    if candidate.location_id:
        return {"location_id": candidate.location_id, "placed_by": PlacedBy.ALIAS, "planned_landmark": None}
    planned = PlannedLandmark(
        name=candidate.name, lat=candidate.lat, lng=candidate.lng, kind=candidate.kind,
        area_id=candidate.state_id,
    )
    return {
        "location_id": f"{location.PLANNED_POINT_PREFIX}{_slug(candidate.name)}",
        "placed_by": PlacedBy.POINT,
        "planned_landmark": planned,
    }


def _other_sites(primary: Candidate, others: list[Candidate]) -> tuple[OtherSite, ...]:
    """The other places as other sites: one for one place, never the primary."""
    sites: list[OtherSite] = []
    seen = {_place_key(primary)}
    for c in others:
        if _place_key(c) in seen:
            continue
        seen.add(_place_key(c))
        if c.location_id:
            sites.append(OtherSite(name=c.name, location_id=c.location_id))
        else:
            sites.append(OtherSite(name=c.name, planned_landmark=PlannedLandmark(
                name=c.name, lat=c.lat, lng=c.lng, kind=c.kind, area_id=c.state_id)))
    return tuple(sites)


def _place_key(c: Candidate) -> tuple:
    return (c.location_id,) if c.location_id else (round(c.lat, 5), round(c.lng, 5))


def _promote(landmark: PlannedLandmark) -> str | None:
    """Create (or reuse) the level-4 point for a planned landmark, or None when
    clear-api gives none or is down. No source point is sent: the rules of
    place_signal decided already."""
    try:
        promo = location.find_or_create_landmark_l4(
            name=landmark.name, lat=landmark.lat, lng=landmark.lng, kind=landmark.kind,
        )
    except _OUTAGES as exc:
        logger.warning("[place] promoting %r failed: %s", landmark.name, exc)
        return None
    if promo.get("abortedReason") or not promo.get("locationId"):
        logger.warning("[place] promoting %r gave no location: %s", landmark.name, promo.get("abortedReason"))
        return None
    return promo["locationId"]


def _materialise(placement: Placement, *, fallback: tuple[str | None, PlacedBy]) -> Placement:
    """Create the points a planned Placement keeps: the primary location, then
    each other site. When the primary point cannot be created, the signal
    takes ``fallback`` (the source's location, or the area for a text-only
    signal), never a planned placeholder; a site that cannot be created is
    dropped."""
    if placement.planned_landmark is not None:
        created = _promote(placement.planned_landmark)
        if created:
            placement = replace(placement, location_id=created, planned_landmark=None)
        else:
            location_id, placed_by = fallback
            placement = replace(placement, location_id=location_id, placed_by=placed_by,
                                planned_landmark=None, resolved_name=None)
    sites = []
    for site in placement.other_sites:
        if site.planned_landmark is None:
            sites.append(site)
            continue
        created = _promote(site.planned_landmark)
        if created and created != placement.location_id:
            sites.append(OtherSite(name=site.name, location_id=created))
    return replace(placement, other_sites=tuple(sites))


_LATIN_WORD = re.compile(r"[a-z]+")
_ARTICLES = frozenset({"al", "el", "ad", "ed", "an", "as", "at", "ar", "az", "ash"})


def text_spelling(name: str, text: str) -> tuple[bool, str | None]:
    """Whether the text gives the name (D-0282: a named place counts only when
    the text names it), and the post's own Arabic spelling of it. Latin: each
    word of the name is in the text, up to spelling ("Dumayyah" / "Dumaya")
    and a leading article. Arabic text: the post's Arabic spelling of the name
    exists (``arabic_spelling``), and is kept for the lookups: an Arabic place
    alias or GeoNames' Arabic name matches it exactly."""
    if not name or not text:
        return False, None
    arabic = location.arabic_spelling(text, name)
    words = [w for w in _LATIN_WORD.findall(name.casefold()) if w not in _ARTICLES]
    if words:
        keys = {geoparser.latin_name_key(w) for w in _LATIN_WORD.findall(text.casefold())}
        if all(geoparser.latin_name_key(w) in keys for w in words):
            return True, arabic
    return arabic is not None, arabic


def name_in_text(name: str, text: str) -> bool:
    """Whether the text gives the name (see ``text_spelling``)."""
    return text_spelling(name, text)[0]


def _names_the_text_gives(names: list[str], text: str) -> list[tuple[str, str | None]]:
    """The names the text gives, each with the post's Arabic spelling. A name
    the text gives only as a landmark ("southwest of El Obeid") is left out:
    nothing happened there (#1711)."""
    kept = []
    for name in names:
        given, arabic = text_spelling(name, text)
        if given and not only_a_landmark(name, arabic, text):
            kept.append((name, arabic))
        elif given:
            logger.info("[place] %r is only a landmark in the text: not a site", name)
    return kept


#: Words just before a name that make it a landmark: the post uses the place
#: to say where something else is. The model lists such places as sites even
#: when told not to (place-names-v2 test, #1711), so code decides.
_LANDMARK_BEFORE = re.compile(
    r"(?:\b(?:north|south|east|west)(?:-?(?:east|west))?(?:ern)?\s+of"
    r"|\bnear(?:by)?|\bclose(?:r)?\s+to|\btowards?"
    r"|\bkm\s+(?:\w+\s+){0,2}(?:of|from)"
    r"|\bkilomet(?:re|er)s?\s+(?:\w+\s+){0,2}(?:of|from)"
    r"|(?:شمال|جنوب|شرق|غرب)ي?(?:\s+(?:شرق|غرب)ي?)?"
    r"|بالقرب\s+من|قرب|على\s+بعد\s+[^،.\n]{0,25}\s+من)"
    r"\s+(?:the\s+)?(?:(?:town|city|village)\s+of\s+)?(?:مدينة\s+|بلدة\s+|قرية\s+)?"
    r"(?:(?:al|el|ad|ed|an|en|ar|er|as|es|ash|esh|at|et)[- ])?$",
    re.IGNORECASE,
)


def only_a_landmark(name: str, arabic: str | None, text: str) -> bool:
    """Whether every place the text writes the name, it writes it as a
    landmark ("40 km from Nyala", "غرب مدينة الأبيض"). Mentions are found
    with the spelling rules of ``text_spelling`` ("Nyalla" is "Nyala"). False
    when the text also names it as a site, or no mention is found."""
    starts = _mentions(name, text)
    if arabic:
        starts += [m.start() for m in re.finditer(re.escape(arabic), text)]
    if not starts:
        return False
    return all(_LANDMARK_BEFORE.search(text[max(0, i - 60):i]) for i in starts)


def _mentions(name: str, text: str) -> list[int]:
    """Where the text writes a Latin name: the start of each run of words
    that matches the name word for word up to spelling, with an optional
    leading article."""
    return [start for start, _ in _mention_spans(name, text)]


def _mention_spans(name: str, text: str) -> list[tuple[int, int]]:
    """``_mentions`` with the end of each mention too."""
    keys = [geoparser.latin_name_key(w) for w in _LATIN_WORD.findall(name.casefold()) if w not in _ARTICLES]
    if not keys:
        return []
    words = [(m.start(), m.end(), geoparser.latin_name_key(m.group())) for m in _LATIN_WORD.finditer(text.casefold())]
    return [(words[k][0], words[k + len(keys) - 1][1]) for k in range(len(words) - len(keys) + 1)
            if [w for _, _, w in words[k:k + len(keys)]] == keys]


#: Words that name a kind of facility, not a place. "the airport" alone
#: matches nothing in the gazetteer; "Nyala Airport" does.
_FACILITY_WORDS = frozenset({
    "airport", "airstrip", "airbase", "base", "hospital", "clinic", "market", "camp", "bridge", "dam",
    "power", "station", "plant", "refinery", "university", "prison", "garrison", "headquarters",
    "hq", "school", "mosque", "port", "the", "main", "military", "general", "teaching", "central",
})


def _is_bare_facility(name: str) -> bool:
    """Whether a name is only facility words ("airport", "the main market")."""
    words = _LATIN_WORD.findall(name.casefold())
    return bool(words) and all(w in _FACILITY_WORDS for w in words)


def _qualify_facilities(
    spelled: list[tuple[str, str | None]], *, town: str | None = None, text: str = "",
) -> list[tuple[str, str | None]]:
    """Give a bare facility word the town the same post ties it to: "airport"
    in a post about Nyala becomes "Nyala Airport". The town is the one the
    text links to the word ("the airport in Beliel", "Beliel airport"), else
    the only town the post names (``town``, the primary of a text-only
    signal, counts as one). With several towns and no link, the word stays
    as it is (a miss), never the wrong town's facility."""
    towns = [n for n, _ in spelled if not any(w in _FACILITY_WORDS for w in _LATIN_WORD.findall(n.casefold()))]
    if town and town not in towns:
        towns.insert(0, town)
    out = []
    for name, arabic in spelled:
        if _is_bare_facility(name):
            words = [w for w in _LATIN_WORD.findall(name.casefold()) if w != "the"]
            owner = _linked_town(words[-1], towns, text) or (towns[0] if len(towns) == 1 else None)
            if owner:
                name = f"{owner} {' '.join(w.capitalize() for w in words)}"
        out.append((name, arabic))
    return out


def _linked_town(facility: str, towns: list[str], text: str) -> str | None:
    """The town the text writes right next to a facility word: "<town>
    airport", "airport in/of/at <town>"."""
    low = text.casefold()
    for name in towns:
        town = re.escape(name.casefold())
        if re.search(rf"{town}\s+{facility}|{facility}\s+(?:in|of|at|near)\s+(?:the\s+town\s+of\s+)?{town}", low):
            return name
    return None


def _whole_text(title: str | None, description: str | None) -> str:
    return "\n".join(part.strip() for part in (title, description) if part and part.strip())


def _km(a: tuple[float, float], b: tuple[float, float]) -> float:
    """Great-circle distance between two (lat, lng) points."""
    (lat1, lng1), (lat2, lng2) = a, b
    p = math.pi / 180
    h = (math.sin((lat2 - lat1) * p / 2) ** 2
         + math.cos(lat1 * p) * math.cos(lat2 * p) * math.sin((lng2 - lng1) * p / 2) ** 2)
    return 12742 * math.asin(math.sqrt(h))


def _slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", name.casefold()).strip("-") or "place"
