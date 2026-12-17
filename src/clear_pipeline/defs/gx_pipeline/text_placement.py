"""Shared GX placement hook — ports the sudan-war-x LLM text placer into the GX
medallion path (C-2174).

The legacy connector drain resolves a signal's location from its text with
``locate_from_text`` (`defs/signals/placement.py`). The GX path only ran the
regex geoparser, so a free-text source such as Darfur24 fell back to its
country level-0 row. This module reuses the SAME placer and exposes the two
values the ``_geo`` asset folds onto a row: the resolved ``locationId`` (the
signal is then CREATED at that place by ``_push``) and the grouping
``districtKey``.

``plan`` controls granularity. With ``plan=False`` (the default while testing)
the placer PROMOTES a geocoded place to an L4 point — a clear-api
``find_or_create_landmark_l4`` write — so a signal lands at point level when
the article names a specific place, and ``locationId`` is that point (clear-api
parents it to its district, so ``districtKey`` is unaffected). With
``plan=True`` it reads but never writes, returning any such point as a
``planned_landmark`` the caller declines to promote, so the signal stays at the
containing district.

Every entry point is best-effort: the placer RAISES ``LLMUnavailableError`` on
an LLM/gazetteer outage (and, on the free-text branch, that propagates out of
``locate_in_country``), so a per-signal failure here must leave the signal at
its existing (provider/country) location and let the batch continue.

Branch per source is the caller's concern — pass ``source_point`` for a source
that carries authoritative provider coordinates (ACLED, Dataminr) so the placer
only supplements; omit it for a free-text source (Darfur24) so the placer sets
the primary location. Running a point-bearing source through the free-text
branch would let a text-named landmark override its real coordinates.
"""

from __future__ import annotations

import logging

from clear_pipeline.defs.signals.placement import locate_from_text
from clear_pipeline.providers.location import PlacedBy, Placement

logger = logging.getLogger(__name__)

# placed_by values that are more specific than the country's L0 row. For
# anything else (COUNTRY / NONE) the placer added nothing, so the caller keeps
# whatever location the row already had.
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
    """Resolve a placement from text.

    ``plan=False`` (default) promotes a geocoded place to an L4 point (a
    clear-api write); ``plan=True`` reads only and leaves such a point as a
    ``planned_landmark`` (district-level result). Returns the ``Placement`` on
    success, or ``None`` on any failure — an LLM or gazetteer outage, a
    clear-api error, anything. Best-effort by contract: the caller leaves the
    signal at its existing location when this is ``None``.
    """
    log = log or logger
    try:
        return locate_from_text(title, text, country, country_code=country_code, plan=plan)
    except Exception as exc:  # noqa: BLE001 — best-effort: one signal never aborts the batch
        log.warning("[gx placement] text placement failed, keeping existing location: %s", exc)
        return None


def _best_location_id(placement: Placement) -> str | None:
    # With plan=True a point the placer would promote comes back as a
    # planned_landmark under a placeholder location_id; we have not promoted it
    # (that is a write), so fall back to its containing area — a real id.
    if placement.planned_landmark is not None:
        return placement.area_id
    return placement.location_id or placement.area_id


def resolved_location_id(placement: Placement) -> str | None:
    """The clear-api location id to set on the signal, or ``None`` when the
    placer only reached the country (keep the existing L0 fallback)."""
    if placement.placed_by not in _RESOLVED:
        return None
    return _best_location_id(placement)


def district_key(placement: Placement) -> str | None:
    """A stable grouping token for GX event matching and the
    ``geo_resolution_rate`` check, or ``None`` at country level."""
    if placement.placed_by not in _RESOLVED:
        return None
    return placement.area_id or placement.location_id
