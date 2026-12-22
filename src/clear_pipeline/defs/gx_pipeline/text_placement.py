from __future__ import annotations

import logging

from clear_pipeline.defs.signals.placement import (
    locate_from_text,
    place_signal,
    state_at,
    state_of,
)
from clear_pipeline.providers import geoparser
from clear_pipeline.providers.location import (
    PlacedBy,
    Placement,
    containing_district,
    refresh_locations_cache,
)
from clear_pipeline.signals.config import placement_flow_countries

logger = logging.getLogger(__name__)

_RESOLVED: frozenset[PlacedBy] = frozenset(
    {PlacedBy.ALIAS, PlacedBy.POINT, PlacedBy.DISTRICT_KEPT, PlacedBy.AREA_CHOSEN}
)
_DISTRICTABLE: frozenset[PlacedBy] = _RESOLVED | frozenset({PlacedBy.SOURCE_KEPT})


def plan_from_text(
    title: str | None,
    text: str | None,
    country: str,
    country_code: str | None,
    *,
    plan: bool = False,
    log: logging.Logger | None = None,
) -> Placement | None:
    log = log or logger
    try:
        return locate_from_text(title, text, country, country_code=country_code, plan=plan)
    except Exception as exc:
        log.warning("[gx placement] text placement failed, keeping existing location: %s", exc)
        return None


def plan_from_source_point(
    title: str | None,
    text: str | None,
    country: str,
    source_point: tuple[float, float],
    *,
    country_code: str | None = None,
    source_location_id: str | None = None,
    plan: bool = False,
    log: logging.Logger | None = None,
) -> Placement | None:
    log = log or logger
    try:
        code = country_code or geoparser.country_from_coords(*source_point)
        if not code or code.lower() not in placement_flow_countries():
            return Placement(location_id=source_location_id, placed_by=PlacedBy.SOURCE_KEPT)
        return place_signal(
            title,
            text,
            country,
            country_code=code,
            source_point=source_point,
            source_location_id=source_location_id,
            plan=plan,
        )
    except Exception as exc:
        log.warning("[gx placement] source-point placement failed, keeping the source's coordinates: %s", exc)
        return None


def plan_from_coarse_point(
    title: str | None,
    text: str | None,
    country: str,
    coarse_point: tuple[float, float],
    *,
    country_code: str | None = None,
    plan: bool = False,
    log: logging.Logger | None = None,
) -> Placement | None:
    log = log or logger
    kept = Placement(location_id=None, placed_by=PlacedBy.SOURCE_KEPT)
    try:
        code = country_code or geoparser.country_from_coords(*coarse_point)
        if not code or code.lower() not in placement_flow_countries():
            return kept
        placement = locate_from_text(title, text, country, country_code=code, plan=plan)
        loc_id = resolved_location_id(placement)
        if not loc_id:
            return kept
        point_state = state_at(*coarse_point)
        if point_state is None or state_of(loc_id) != point_state:
            log.info(
                "[gx placement] text placed %s could not be bound to the coarse point's state %s, keeping the coarse point",
                loc_id, point_state,
            )
            return kept
        return placement
    except Exception as exc:
        log.warning("[gx placement] coarse-point placement failed, keeping the coarse point: %s", exc)
        return kept


def country_code_at(
    lat: float | None, lng: float | None, log: logging.Logger | None = None,
) -> str | None:
    if lat is None or lng is None:
        return None
    try:
        return geoparser.country_from_coords(float(lat), float(lng))
    except Exception as exc:
        (log or logger).warning("[gx placement] country-from-coords failed: %s", exc)
        return None


def refresh_locations(log: logging.Logger | None = None) -> None:
    log = log or logger
    try:
        refresh_locations_cache()
    except Exception as exc:
        log.warning("[gx placement] refreshing locations failed, keeping cached locations: %s", exc)


def _best_location_id(placement: Placement) -> str | None:
    if placement.planned_landmark is not None:
        return placement.area_id
    return placement.location_id or placement.area_id


def resolved_location_id(placement: Placement) -> str | None:
    if placement.placed_by not in _RESOLVED:
        return None
    return _best_location_id(placement)


def district_key(placement: Placement, log: logging.Logger | None = None) -> str | None:
    if placement.placed_by not in _DISTRICTABLE:
        return None
    log = log or logger
    try:
        return containing_district(_best_location_id(placement))
    except Exception as exc:
        log.warning("[gx placement] district lookup failed, grouping by existing key: %s", exc)
        return None
