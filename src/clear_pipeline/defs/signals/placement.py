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

_OUTAGES = (
    location.LLMUnavailableError,
    location.LocationsUnavailableError,
    clear_api.ClearApiError,
    clear_api.GraphQLErrors,
    httpx.HTTPError,
)

MAX_NAMED_PLACES = 1 + location.MAX_OTHER_PLACE_NAMES


@dataclass(frozen=True)
class SourceArea:
    district_id: str | None
    state_id: str | None
    country_id: str | None


@dataclass
class Candidate:
    name: str
    lat: float
    lng: float
    kind: str
    location_id: str | None = None
    state_id: str | None = None
    exact: bool = False
    km: float | None = None
    district_record: bool = False
    district_id: str | None = None
    hit_name: str | None = None


@dataclass
class _Lookups:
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
    lat, lng = source_point
    logger.info("[place] source point %s,%s is %s, not a place: reading the text",
                lat, lng, area_of_point(lat, lng) or "a whole area by its name")
    state_id = None
    try:
        state_id = _state_at(lat, lng)
        placement = _place_from_text(title, description, country, country_code=country_code)
    except _OUTAGES as exc:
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
    placed = clear_api.location_placement(lat, lng) or {}
    if placed.get("level") == 1:
        return placed.get("id")
    return _state_of(placed.get("id")) if placed.get("id") else None


def state_at(lat: float, lng: float) -> str | None:
    return _state_at(lat, lng)


def state_of(location_id: str | None) -> str | None:
    return _state_of(location_id)


def source_point(created: dict) -> tuple[float, float, str] | None:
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
    point = source_point(created)
    if point is None or created.get("locationCorrectedAt"):
        return None
    code = geoparser.country_from_coords(point[0], point[1])
    return point if code and code in placement_flow_countries() else None


def place_drained_signal(
    created: dict, title: str | None, text: str | None, *, source_name: str | None = None, plan: bool = False,
) -> Placement | None:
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
            return place_signal(title, text, country, country_code=code, plan=plan)
        except _OUTAGES as exc:
            logger.warning("[place] country-only alert %s stays at its country (%s)", created.get("id"), exc)
            return Placement(location_id=current, placed_by=PlacedBy.COUNTRY, area_id=current)
    lat, lng, location_id = point
    country_code = geoparser.country_from_coords(lat, lng)
    if not country_code or country_code not in placement_flow_countries():
        return None
    try:
        country = _country_name(created.get("generalLocation") or {})
    except _OUTAGES as exc:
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
    if country_code and country_code.lower() in placement_flow_countries():
        return place_signal(title, text, country, country_code=country_code.lower(), plan=plan)
    return location.locate_in_country(title, text, country, country_code=country_code, plan=plan)


def country_only(created: dict) -> tuple[str, str] | None:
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
    names = {x["id"]: x.get("name") for x in location._get_locations() if x.get("level") == 0}
    for loc_id in [loc.get("id"), *(loc.get("ancestorIds") or [])]:
        if loc_id in names:
            return names[loc_id]
    return None


def country_at(lat: float | None, lng: float | None) -> tuple[str, str] | None:
    if lat is None or lng is None:
        return None
    try:
        coords = (float(lat), float(lng))
    except (TypeError, ValueError):
        return None
    try:
        name = _country_name(clear_api.location_placement(*coords) or {})
    except _OUTAGES as exc:
        logger.warning("[place] country at %s,%s unavailable, leaving the signal as it is: %s", *coords, exc)
        return None
    if not name:
        return None
    code = geoparser.country_code_for_name(name)
    return (name, code) if code else None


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
    in_state = [c for c in found.candidates if c.state_id == area.state_id and not c.district_record]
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
        first = elsewhere[0]
        return replace(kept, selected_name=first.name,
                       challenge=ChallengeProposal(lat=first.lat, lng=first.lng, name=first.name))
    primary = min(in_state, key=lambda c: c.km if c.km is not None else math.inf)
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
    hit = None
    if arabic:
        hit = geoparser.exact_gazetteer_match(
            name, country_code, arabic_name=arabic, within_location_id=within_location_id)
    return hit or geoparser.exact_gazetteer_match(name, country_code, within_location_id=within_location_id)


def _exact_in_state(name: str, arabic: str | None, area: SourceArea, country_code: str) -> Candidate | None:
    if not area.state_id:
        return None
    hit = _exact_match(name, arabic, country_code, area.state_id)
    if hit is None:
        return None
    shape = location._area_shape(area.state_id)
    from shapely.geometry import Point

    if shape is None or not shape.contains(Point(hit.lng, hit.lat)):
        return None
    return _mark_district_record(Candidate(
        name=name, lat=hit.lat, lng=hit.lng, kind=hit.kind, location_id=hit.location_id,
        state_id=area.state_id, exact=True,
    ), hit.raw)


def _in_district(name: str, arabic: str | None, area: SourceArea, country_code: str, trace) -> Candidate | None:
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
    if not isinstance(hit, dict) or hit.get("source") == "ALIAS":
        return False
    return (hit.get("featureClass") or "").upper() == "A" and (
        (hit.get("featureCode") or "").upper() in _DISTRICT_RECORD_CODES
    )


def _mark_district_record(candidate: Candidate, hit: dict | None) -> Candidate:
    if isinstance(hit, dict):
        candidate.hit_name = hit.get("name")
    if is_district_record(hit):
        candidate.district_record = True
        placed = clear_api.location_placement(candidate.lat, candidate.lng) or {}
        if placed.get("level") == 2:
            candidate.district_id = placed["id"]
    return candidate


def _country_p_codes() -> dict[str, str]:
    return {
        loc["id"]: (loc.get("pCode") or "").upper()
        for loc in location._get_locations()
        if loc.get("id") and loc.get("level") == 0
    }


def _area_country_code(area_id: str) -> str | None:
    countries = _country_p_codes()
    by_id = {loc["id"]: loc for loc in location._get_locations() if loc.get("id")}
    node, seen = by_id.get(area_id), set()
    while node is not None and node["id"] not in seen:
        if node["id"] in countries:
            return countries[node["id"]] or None
        seen.add(node["id"])
        node = by_id.get((node.get("parent") or {}).get("id") or "")
    return None


def _country_area_id(country_code: str) -> str | None:
    wanted = country_code.upper()
    for loc_id, p_code in _country_p_codes().items():
        if p_code == wanted:
            return loc_id
    return None


def _recordable_area_id(area: SourceArea, country_code: str) -> str | None:
    area_id = area.state_id or area.country_id
    if not area_id:
        return _country_area_id(country_code)
    area_country = _area_country_code(area_id)
    if area_country is None or area_country == country_code.upper():
        return area_id
    return _country_area_id(country_code)


def _miss(name: str, arabic: str | None, area: SourceArea, country_code: str, trace) -> GeocodeMiss | None:
    reason = location._coord_miss_reason(name, arabic, country_code, trace)
    if reason is None:
        return None
    area_id = _recordable_area_id(area, country_code)
    if area_id is None:
        logger.warning(
            "[place] %r stays unrecorded: no area in %s to file it under (point area=%s)",
            name, country_code.upper(), area.state_id or area.country_id or "none",
        )
        return None
    return GeocodeMiss(name, arabic, country_code.upper(), area_id, reason)


def _exact_elsewhere(name: str, arabic: str | None, area: SourceArea, country_code: str) -> Candidate | None:
    if not area.country_id:
        return None
    hit = _exact_match(name, arabic, country_code, area.country_id)
    if hit is None:
        return None
    return _mark_district_record(Candidate(
        name=name, lat=hit.lat, lng=hit.lng, kind=hit.kind, location_id=hit.location_id,
        state_id=_source_area(hit.lat, hit.lng).state_id, exact=True,
    ), hit.raw)


def _place_from_text(
    title: str | None, description: str | None, country: str, *, country_code: str | None,
) -> Placement:
    placed = location.locate_in_country(title, description, country, country_code=country_code, plan=True)
    if not country_code:
        return placed
    text = _whole_text(title, description)
    if placed.placed_by in (PlacedBy.POINT, PlacedBy.ALIAS) and not name_in_text(placed.resolved_name or "", text):
        logger.info("[place] %r is not in the text: keeping the area", placed.resolved_name)
        placed = replace(placed, location_id=placed.area_id, placed_by=PlacedBy.AREA_CHOSEN,
                         planned_landmark=None, resolved_name=None)
    if placed.placed_by is PlacedBy.POINT and is_area_name(placed.resolved_name, country_code):
        logger.info("[place] %r is a whole area, not a place: keeping the area", placed.resolved_name)
        placed = replace(placed, location_id=placed.area_id, placed_by=PlacedBy.AREA_CHOSEN,
                         planned_landmark=None, resolved_name=None)
    arabic = None
    if placed.placed_by in (PlacedBy.POINT, PlacedBy.ALIAS):
        arabic = location.arabic_spelling(text, placed.resolved_name or "")
    if placed.placed_by is PlacedBy.POINT and arabic and not spellings_agree(placed.resolved_name or "", arabic):
        logger.info("[place] %r is not a spelling of the post's %r: keeping the area", placed.resolved_name, arabic)
        placed = replace(placed, location_id=placed.area_id, placed_by=PlacedBy.AREA_CHOSEN,
                         planned_landmark=None, resolved_name=None)
    if placed.placed_by in (PlacedBy.POINT, PlacedBy.ALIAS) and only_a_landmark(
        placed.resolved_name or "", arabic, text,
    ):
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
            town = before.location_id if before.planned_landmark is None else (
                round(before.planned_landmark.lat, 5), round(before.planned_landmark.lng, 5))
    placed = _with_other_sites_from_text(placed, title, description, country, country_code, text, not_a_site=town)
    return _first_site_over_a_state(placed, country, country_code)


def _first_site_over_a_state(placed: Placement, country: str, country_code: str) -> Placement:
    if placed.placed_by is not PlacedBy.AREA_CHOSEN or not placed.other_sites:
        return placed
    if placed.location_type == "displacement" or _levels().get(placed.location_id or "") != 1:
        return placed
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
    if location._names_country_or_state(name, country):
        return True
    if geoparser.latin_name_key(name):
        return False
    try:
        hit = clear_api.resolve_gazetteer_location(name, country_code=country_code.upper()) or {}
    except Exception as exc:
        logger.info("[place] state-name check for %r failed: %s", name, exc)
        return True
    return bool(hit.get("exact")) and location._names_country_or_state(hit.get("name") or "", country)


def _with_other_sites_from_text(
    placed: Placement, title: str | None, description: str | None, country: str, country_code: str, text: str,
    *, not_a_site: str | tuple[float, float] | None = None,
) -> Placement:
    state_id = _state_of(placed.area_id or placed.location_id)
    shape = location._area_shape(state_id) if state_id else None
    if shape is None:
        return placed
    from shapely.geometry import Point

    taken = {(placed.resolved_name or "").casefold()}
    spelled = _names_the_text_gives(
        [n for n in location.named_places(title, description, country) if n.casefold() not in taken], text,
    )[: location.MAX_OTHER_PLACE_NAMES]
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
            continue
        if not hit.location_id and location._may_share_an_areas_name(hit) and geoparser.gazetteer_names_area(
            name, country_code, arabic_name=arabic,
        ):
            continue
        raw = hit.raw if isinstance(hit.raw, dict) else {}
        if is_district_record(raw):
            continue
        if marked_as_district(name, arabic, text) and _district_named_by(name, raw.get("name"), hit.lat, hit.lng):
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
    parents = {loc["id"]: (loc.get("parent") or {}).get("id") for loc in location._get_locations() if loc.get("id")}
    levels = _levels()
    seen = 0
    while location_id and seen < 8:
        if levels.get(location_id) == 1:
            return location_id
        location_id, seen = parents.get(location_id), seen + 1
    return None


def _district_not_point(placed: Placement, country_code: str) -> Placement:
    landmark = placed.planned_landmark
    try:
        hit = clear_api.resolve_gazetteer_location(
            placed.resolved_name or landmark.name, country_code=country_code.upper(),
            within_location_id=landmark.area_id,
        )
    except Exception as exc:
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
    return replace(placed, location_id=placed.area_id, placed_by=PlacedBy.AREA_CHOSEN,
                   planned_landmark=None, resolved_name=None)


DISTRICT_TOWN_NEAR_KM = 10.0


def _district_named_by(name: str, hit_name: str | None, lat: float, lng: float) -> str | None:
    district = clear_api.location_placement(lat, lng) or {}
    if district.get("level") != 2:
        return None
    key = geoparser.latin_name_key(location._district_core_name(district.get("name") or ""))
    if key and key in {geoparser.latin_name_key(n) for n in (name, hit_name) if n}:
        return district.get("id")
    return None


_DISTRICT_AFTER = re.compile(r"[\s,]*(?:locality|district|county)\b", re.IGNORECASE)
_DISTRICT_BEFORE = re.compile(
    r"(?:\b(?:locality|district|county)\s+of\s+(?:the\s+)?|(?:محلية|محافظة)\s+)"
    r"(?:(?:al|el|ad|ed|an|en|ar|er|as|es|ash|esh|at|et)[- ])?$",
    re.IGNORECASE,
)


_TOWN_AFTER = re.compile(r"[\s,]*(?:town|city|village)\b", re.IGNORECASE)
_TOWN_BEFORE = re.compile(
    r"(?:\b(?:town|city|village)\s+of\s+(?:the\s+)?|(?:مدينة|بلدة|قرية)\s+)"
    r"(?:(?:al|el|ad|ed|an|en|ar|er|as|es|ash|esh|at|et)[- ])?$",
    re.IGNORECASE,
)


def marked_as_district(name: str, arabic: str | None, text: str) -> bool:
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
    except Exception as exc:
        logger.info("[place] locality check for %r failed: %s", name, exc)
        return placed
    if district_id is None:
        return placed
    logger.info("[place] %r is written as a locality: keeping the district, not its town", name)
    return replace(placed, location_id=district_id, placed_by=PlacedBy.DISTRICT_KEPT,
                   area_id=district_id, planned_landmark=None)


def _as_location(candidate: Candidate) -> dict:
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
    return text_spelling(name, text)[0]


def _names_the_text_gives(names: list[str], text: str) -> list[tuple[str, str | None]]:
    kept = []
    for name in names:
        given, arabic = text_spelling(name, text)
        if given and not only_a_landmark(name, arabic, text):
            kept.append((name, arabic))
        elif given:
            logger.info("[place] %r is only a landmark in the text: not a site", name)
    return kept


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
    starts = _mentions(name, text)
    if arabic:
        starts += [m.start() for m in re.finditer(re.escape(arabic), text)]
    if not starts:
        return False
    return all(_LANDMARK_BEFORE.search(text[max(0, i - 60):i]) for i in starts)


def _mentions(name: str, text: str) -> list[int]:
    return [start for start, _ in _mention_spans(name, text)]


def _mention_spans(name: str, text: str) -> list[tuple[int, int]]:
    keys = [geoparser.latin_name_key(w) for w in _LATIN_WORD.findall(name.casefold()) if w not in _ARTICLES]
    if not keys:
        return []
    words = [(m.start(), m.end(), geoparser.latin_name_key(m.group())) for m in _LATIN_WORD.finditer(text.casefold())]
    return [(words[k][0], words[k + len(keys) - 1][1]) for k in range(len(words) - len(keys) + 1)
            if [w for _, _, w in words[k:k + len(keys)]] == keys]


_FACILITY_WORDS = frozenset({
    "airport", "airstrip", "airbase", "base", "hospital", "clinic", "market", "camp", "bridge", "dam",
    "power", "station", "plant", "refinery", "university", "prison", "garrison", "headquarters",
    "hq", "school", "mosque", "port", "the", "main", "military", "general", "teaching", "central",
})


def _is_bare_facility(name: str) -> bool:
    words = _LATIN_WORD.findall(name.casefold())
    return bool(words) and all(w in _FACILITY_WORDS for w in words)


def _qualify_facilities(
    spelled: list[tuple[str, str | None]], *, town: str | None = None, text: str = "",
) -> list[tuple[str, str | None]]:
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
    low = text.casefold()
    for name in towns:
        town = re.escape(name.casefold())
        if re.search(rf"{town}\s+{facility}|{facility}\s+(?:in|of|at|near)\s+(?:the\s+town\s+of\s+)?{town}", low):
            return name
    return None


def _whole_text(title: str | None, description: str | None) -> str:
    return "\n".join(part.strip() for part in (title, description) if part and part.strip())


def _km(a: tuple[float, float], b: tuple[float, float]) -> float:
    (lat1, lng1), (lat2, lng2) = a, b
    p = math.pi / 180
    h = (math.sin((lat2 - lat1) * p / 2) ** 2
         + math.cos(lat1 * p) * math.cos(lat2 * p) * math.sin((lng2 - lng1) * p / 2) ** 2)
    return 12742 * math.asin(math.sqrt(h))


def _slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", name.casefold()).strip("-") or "place"
