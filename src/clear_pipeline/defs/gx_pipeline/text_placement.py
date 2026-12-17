from __future__ import annotations

import logging

from clear_pipeline.defs.signals.placement import locate_from_text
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


def refresh_locations() -> None:
    refresh_locations_cache()


def _best_location_id(placement: Placement) -> str | None:
    if placement.planned_landmark is not None:
        return placement.area_id
    return placement.location_id or placement.area_id


def resolved_location_id(placement: Placement) -> str | None:
    if placement.placed_by not in _RESOLVED:
        return None
    return _best_location_id(placement)


def district_key(placement: Placement) -> str | None:
    if placement.placed_by not in _RESOLVED:
        return None
    return containing_district(_best_location_id(placement))
