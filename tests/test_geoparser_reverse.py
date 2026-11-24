"""Unit tests for `geoparser.location_ids_from_coords` — the reverse-geocode
helper that turns a coordinate into admin-1/admin-2 CLEAR location ids.

Consolidated here from the context-branch ingest (C-1445 slice 4): the helper
lives with the rest of the geoparser now, so it is tested where it lives. The
end-to-end wiring (a routed signal's chunk picking up these ids) is covered by
test_router_context.py.
"""

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from clear_pipeline.providers import clear_api, geoparser, nominatim

_LOG = SimpleNamespace(warning=lambda *a, **k: None, info=lambda *a, **k: None)


def _resolve(mapping):
    """A fake resolve_location keyed on (name, admin_level)."""
    return lambda *, name, admin_level: mapping.get((name, admin_level))


def test_resolves_district_and_state_finest_first():
    reverse_ret = {"address": {"county": "Gezira", "state": "Al Jazirah", "country": "Sudan"}}
    mapping = {("Gezira", 2): "loc-a2", ("Al Jazirah", 1): "loc-a1"}
    with patch.object(nominatim, "reverse", return_value=reverse_ret), \
         patch.object(clear_api, "resolve_location", side_effect=_resolve(mapping)):
        ids = geoparser.location_ids_from_coords(14.0, 33.4, log=_LOG)
    assert ids == ["loc-a2", "loc-a1"]


def test_state_district_and_region_aliases_are_accepted():
    # LocationIQ sometimes labels the admin-2 "state_district" and admin-1 "region".
    reverse_ret = {"address": {"state_district": "Kassala District", "region": "Kassala"}}
    mapping = {("Kassala District", 2): "loc-d", ("Kassala", 1): "loc-s"}
    with patch.object(nominatim, "reverse", return_value=reverse_ret), \
         patch.object(clear_api, "resolve_location", side_effect=_resolve(mapping)):
        ids = geoparser.location_ids_from_coords(15.4, 36.4, log=_LOG)
    assert ids == ["loc-d", "loc-s"]


def test_geocoder_off_returns_empty():
    with patch.object(nominatim, "reverse", return_value=None):
        assert geoparser.location_ids_from_coords(14.0, 33.4, log=_LOG) == []


def test_reverse_exception_is_swallowed():
    with patch.object(nominatim, "reverse", side_effect=RuntimeError("circuit open")):
        assert geoparser.location_ids_from_coords(14.0, 33.4, log=_LOG) == []


def test_unresolved_names_are_dropped():
    # Reverse-geocode succeeds but neither admin name maps to a CLEAR location.
    reverse_ret = {"address": {"county": "Nowhere", "state": "Elsewhere"}}
    with patch.object(nominatim, "reverse", return_value=reverse_ret), \
         patch.object(clear_api, "resolve_location", return_value=None):
        assert geoparser.location_ids_from_coords(0.0, 0.0, log=_LOG) == []


def test_duplicate_ids_are_deduped():
    # A district and its state can resolve to the same CLEAR row; keep one.
    reverse_ret = {"address": {"county": "X", "state": "X"}}
    with patch.object(nominatim, "reverse", return_value=reverse_ret), \
         patch.object(clear_api, "resolve_location", return_value="loc-same"):
        assert geoparser.location_ids_from_coords(1.0, 1.0, log=_LOG) == ["loc-same"]


def test_clear_api_error_propagates():
    # A 4xx from resolve_location is a permanent payload error, not best-effort —
    # it surfaces so a caller's retry/skip policy can act on it.
    reverse_ret = {"address": {"county": "Gezira"}}
    with patch.object(nominatim, "reverse", return_value=reverse_ret), \
         patch.object(clear_api, "resolve_location",
                      side_effect=clear_api.ClearApiError("bad request")), \
         pytest.raises(clear_api.ClearApiError):
        geoparser.location_ids_from_coords(14.0, 33.4, log=_LOG)


def test_missing_address_block_returns_empty():
    with patch.object(nominatim, "reverse", return_value={"display_name": "somewhere"}):
        assert geoparser.location_ids_from_coords(14.0, 33.4, log=_LOG) == []
