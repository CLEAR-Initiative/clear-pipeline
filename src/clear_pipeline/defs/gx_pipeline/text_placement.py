from __future__ import annotations

import logging

from clear_pipeline.defs.signals.placement import locate_from_text, place_signal
from clear_pipeline.providers import geoparser
from clear_pipeline.providers.location import (
    PlacedBy,
    Placement,
    containing_district,
    refresh_locations_cache,
)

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
