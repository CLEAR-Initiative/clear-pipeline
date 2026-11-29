"""place_signal: one function for the location of a signal (Exponential #1691).

One case for each requirement row of V6 under "The flow", "The gazetteer"
and "The selection". The tests check the returned Placement, not the calls
inside. clear-api, the gazetteer and the model are replaced at the connector
boundary by a small fake Sudan:

    South Darfur (state)   districts Nyala, Beliel
    North Darfur (state)   district El Fasher
"""

from __future__ import annotations

import difflib
from contextlib import contextmanager
from unittest.mock import patch

import httpx
import openai
import pytest

from shapely.geometry import Point, box, mapping

from clear_pipeline.defs.signals.placement import place_signal
from clear_pipeline.providers import clear_api, geoparser, location
from clear_pipeline.providers.location import PlacedBy

SUDAN = {"id": "sd", "name": "Sudan", "level": 0, "parent": None}
SOUTH_DARFUR = {"id": "sd-sdr", "name": "South Darfur", "level": 1, "parent": {"id": "sd"}}
NORTH_DARFUR = {"id": "sd-ndr", "name": "North Darfur", "level": 1, "parent": {"id": "sd"}}
NYALA = {"id": "sd-sdr-nyala", "name": "Nyala", "level": 2, "parent": {"id": "sd-sdr"}}
BELIEL = {"id": "sd-sdr-beliel", "name": "Beliel", "level": 2, "parent": {"id": "sd-sdr"}}
FASHER = {"id": "sd-ndr-fasher", "name": "El Fasher", "level": 2, "parent": {"id": "sd-ndr"}}
LOCATIONS = [SUDAN, SOUTH_DARFUR, NORTH_DARFUR, NYALA, BELIEL, FASHER]

SHAPES = {
    "sd": box(22.0, 8.0, 30.0, 18.0),
    "sd-sdr": box(24.0, 10.0, 26.0, 13.0),
    "sd-ndr": box(24.0, 13.0, 27.0, 16.0),
    "sd-sdr-nyala": box(24.5, 11.5, 25.5, 12.5),
    "sd-sdr-beliel": box(25.5, 11.5, 26.0, 12.5),
    "sd-ndr-fasher": box(24.5, 13.0, 26.0, 14.5),
}
PARENTS = {loc["id"]: (loc["parent"] or {}).get("id") for loc in LOCATIONS}

#: The source's coordinates of most cases: inside Nyala district.
SOURCE = (12.0, 24.9)


def _hit(name: str, lat: float, lng: float, *, fc: str = "P", code: str = "PPL", alias: str | None = None) -> dict:
    return {"name": name, "latitude": lat, "longitude": lng, "featureClass": fc, "featureCode": code,
            "countryCode": "SD", "source": "ALIAS" if alias else "GEONAMES", "locationId": alias}


#: The fake gazetteer: one entry per normalised spelling, towns first.
GAZETTEER: dict[str, list[dict]] = {
    "nyala": [_hit("Nyala", 12.05, 24.88)],
    "hai al-matar": [_hit("Hai al-Matar", 12.06, 24.95)],
    "kass": [_hit("Kass", 12.5, 24.28)],
    "beliel": [_hit("Beliel", 11.9, 25.6)],
    "al fasher": [_hit("Al Fasher", 13.6, 25.3, fc="A", code="ADM2")],
    "kutum": [_hit("Kutum", 14.2, 24.66)],
    "nyala airport": [_hit("Nyala Airport", 12.054, 24.956, fc="S", code="AIRP")],
    "tawila": [_hit("Tawila", 13.5, 24.9)],
}


def _resolve_gazetteer(name, country_code=None, min_similarity=None, within_location_id=None):
    """clear-api's resolveGazetteerLocation, on GAZETTEER: exact first, then a
    fuzzy match, each only inside ``within_location_id`` when given."""
    inside = SHAPES.get(within_location_id) if within_location_id else None
    if within_location_id and inside is None:
        return None

    def ok(h):
        # A country-wide place alias is returned whatever the area (clear-api's findPlaceAlias).
        return inside is None or h["source"] == "ALIAS" or inside.contains(Point(h["longitude"], h["latitude"]))

    key = name.casefold().strip()
    for h in GAZETTEER.get(key, []):
        if ok(h):
            return {**h, "score": 1.0, "exact": True}
    best = None
    for spelling, hits in GAZETTEER.items():
        ratio = difflib.SequenceMatcher(None, spelling, key).ratio()
        for h in hits:
            if ratio >= 0.75 and ok(h) and (best is None or ratio > best[0]):
                best = (ratio, h)
    return None if best is None else {**best[1], "score": best[0], "exact": False}


def _location_placement(lat, lng):
    """clear-api's locationPlacement: the smallest area holding the point."""
    p = Point(lng, lat)
    for level in (2, 1, 0):
        for loc in LOCATIONS:
            if loc["level"] == level and SHAPES[loc["id"]].contains(p):
                chain, node = [], PARENTS[loc["id"]]
                while node:
                    chain.append(node)
                    node = PARENTS[node]
                return {"id": loc["id"], "name": loc["name"], "level": level, "ancestorIds": chain}
    return None


class _FakeLLM:
    """The `signal` provider: answers the place-names prompt with `names`,
    the location prompt with `area`, and the Arabic spelling with `arabic`."""

    last_usage = None

    def __init__(self, names, area, arabic, fail):
        self.names, self.area, self.arabic, self.fail = names, area, arabic, fail

    def complete_structured(self, *, system, user, schema, **_):
        if self.fail:
            raise openai.APIConnectionError(request=httpx.Request("POST", "https://openrouter.ai"))
        if schema is location._PlaceNames:
            return schema(place_names=list(self.names))
        if schema is location._ArabicSpelling:
            return schema(place_name_ar=self.arabic.get(user.rsplit(": ", 1)[-1]))
        return schema(**(self.area or {}))


@contextmanager
def world(*, names=(), area=None, arabic=None, llm_fails=False, promote_fails=False):
    """Run place_signal against the fake Sudan. Yields the list of points
    promoted to level-4 locations."""
    promoted: list[dict] = []

    def promote(*, name, lat, lng, kind, **kw):
        if promote_fails:
            raise clear_api.ClearApiError("clear-api down")
        promoted.append({"name": name, "lat": lat, "lng": lng, **kw})
        return {"locationId": f"l4-{name}", "reused": False, "abortedReason": None}

    llm = _FakeLLM(names, area, arabic or {}, llm_fails)
    with (
        patch.object(location, "get_locations", return_value=LOCATIONS),
        patch.object(location, "get_locations_by_level",
                     side_effect=lambda level: [x for x in LOCATIONS if x["level"] == level]),
        patch.object(location, "get_location_with_geometry",
                     side_effect=lambda i: {"id": i, "geometry": mapping(SHAPES[i]) if i in SHAPES else None}),
        patch.object(location, "make_llm_provider", return_value=llm),
        patch.object(location, "find_or_create_landmark_l4", side_effect=promote),
        patch.object(clear_api, "resolve_gazetteer_location", side_effect=_resolve_gazetteer),
        patch.object(clear_api, "location_placement", side_effect=_location_placement),
        patch.object(geoparser.settings, "geoparser_use_gazetteer", True),
        patch.object(geoparser.nominatim, "search", return_value=[]),
    ):
        location.invalidate_locations_cache()
        yield promoted
    location.invalidate_locations_cache()


def _place(text: str, *, source=SOURCE, plan=True, title="Report"):
    return place_signal(title, text, "Sudan", country_code="sd", source_point=source,
                        source_location_id="sd-source-point", plan=plan)


# ── 1. A source point and an exact place in the same state ──────────────────


def test_an_exact_place_in_the_same_state_is_the_primary_location():
    text = "Shelling hit Hai al-Matar in Nyala this morning."
    with world(names=["Hai al-Matar"]):
        placed = _place(text)
    assert placed.placed_by is PlacedBy.POINT
    assert placed.resolved_name == "Hai al-Matar"
    assert (placed.planned_landmark.lat, placed.planned_landmark.lng) == (12.06, 24.95)
    assert placed.challenge is None


def test_an_exact_place_in_another_district_of_the_same_state_still_wins():
    # Kass is in South Darfur but outside Nyala district, where the source is.
    with world(names=["Kass"]):
        placed = _place("Clashes reported in Kass town.")
    assert placed.placed_by is PlacedBy.POINT and placed.resolved_name == "Kass"
    assert placed.challenge is None


def test_no_named_place_keeps_the_source_point():
    with world(names=[]):
        placed = _place("Gunfire heard overnight.")
    assert placed.placed_by is PlacedBy.SOURCE_KEPT
    assert placed.location_id == "sd-source-point"


def test_without_plan_the_kept_place_becomes_a_level_4_point():
    with world(names=["Hai al-Matar"]) as promoted:
        placed = _place("Shelling hit Hai al-Matar in Nyala.", plan=False)
    assert placed.location_id == "l4-Hai al-Matar" and placed.planned_landmark is None
    # The rules decide: no source point is sent to the promote (no different_a2 abort).
    assert promoted == [{"name": "Hai al-Matar", "lat": 12.06, "lng": 24.95}]


def test_with_plan_nothing_is_written():
    with world(names=["Hai al-Matar"]) as promoted:
        _place("Shelling hit Hai al-Matar in Nyala.")
    assert promoted == []


# ── 2. A place in a different state ─────────────────────────────────────────


def test_a_place_in_another_state_keeps_the_source_point_and_proposes_the_place():
    # The source is in Nyala (South Darfur); Kutum is in North Darfur.
    with world(names=["Kutum"]) as promoted:
        placed = _place("Drone strike on the market in Kutum.", plan=False)
    assert placed.placed_by is PlacedBy.SOURCE_KEPT
    assert placed.location_id == "sd-source-point"
    assert placed.challenge is not None
    assert (placed.challenge.lat, placed.challenge.lng, placed.challenge.name) == (14.2, 24.66, "Kutum")
    assert promoted == []  # nothing is created for a proposed place


def test_a_place_in_the_same_state_wins_over_one_in_another_state():
    with world(names=["Kutum", "Kass"]):
        placed = _place("Fighters moved from Kutum to Kass.")
    assert placed.resolved_name == "Kass" and placed.challenge is None


# ── 3. A fuzzy match counts only in the district of the source point ───────


def test_a_fuzzy_match_in_the_district_of_the_source_is_kept():
    # "Nyalla" is a near spelling of Nyala, inside the source's district.
    with world(names=["Nyalla"]):
        placed = _place("Explosions reported in Nyalla.")
    assert placed.placed_by is PlacedBy.POINT and placed.resolved_name == "Nyalla"
    assert (placed.planned_landmark.lat, placed.planned_landmark.lng) == (12.05, 24.88)


def test_a_fuzzy_match_in_another_district_is_not_kept_and_goes_to_the_queue():
    # "Beleil" is a near spelling of Beliel: same state, another district.
    with world(names=["Beleil"]):
        placed = _place("Explosions reported in Beleil.")
    assert placed.placed_by is PlacedBy.SOURCE_KEPT and placed.challenge is None
    assert [(m.name, m.reason) for m in placed.misses] == [("Beleil", "NO_MATCH")]


def test_a_name_the_gazetteer_does_not_know_goes_to_the_queue():
    with world(names=["Dumayyah camp"]):
        placed = _place("Airstrikes around Dumayyah camp.")
    assert placed.placed_by is PlacedBy.SOURCE_KEPT
    assert [(m.name, m.reason, m.area_id) for m in placed.misses] == [("Dumayyah camp", "NO_MATCH", "sd-sdr")]


# ── 4. A district record gives a district, not a point ──────────────────────


def test_a_district_record_in_the_same_state_does_not_move_the_source_point():
    # "Al Fasher" has only a district record (ADM2). The source is in El Fasher.
    with world(names=["Al Fasher"]):
        placed = _place("Shelling on Al Fasher.", source=(13.7, 25.2))
    assert placed.placed_by is PlacedBy.SOURCE_KEPT
    assert placed.planned_landmark is None and placed.challenge is None


def test_a_district_record_in_another_state_proposes_the_district():
    with world(names=["Al Fasher"]):
        placed = _place("Shelling on Al Fasher.")
    assert placed.placed_by is PlacedBy.SOURCE_KEPT
    assert placed.challenge is not None and placed.challenge.name == "Al Fasher"


def test_without_a_source_point_a_district_record_gives_the_district():
    area = {"location_id": "sd-ndr", "place_name": "Al Fasher"}
    with world(area=area) as promoted:
        placed = place_signal("Report", "Shelling on Al Fasher.", "Sudan", country_code="sd", plan=False)
    assert placed.placed_by is PlacedBy.DISTRICT_KEPT
    assert placed.location_id == "sd-ndr-fasher" and placed.planned_landmark is None
    assert promoted == []


def test_without_a_source_point_a_town_still_becomes_a_point():
    area = {"location_id": "sd-ndr", "place_name": "Kutum"}
    with world(area=area) as promoted:
        placed = place_signal("Report", "Drone strike on Kutum.", "Sudan", country_code="sd", plan=False)
    assert placed.placed_by is PlacedBy.POINT and placed.location_id == "l4-Kutum"
    assert [p["name"] for p in promoted] == ["Kutum"]


# ── 5. Several sites: the nearest is the primary location ───────────────────


def test_the_place_nearest_to_the_source_is_primary_and_the_others_are_other_sites():
    # The source (12.0, 24.9) is next to Nyala town; Kass is 70 km away.
    text = "Airstrikes hit Kass and Nyala on Tuesday."
    with world(names=["Kass", "Nyala"]):
        placed = _place(text)
    assert placed.resolved_name == "Nyala"
    assert [(s.name, s.planned_landmark.lat) for s in placed.other_sites] == [("Kass", 12.5)]


def test_other_sites_become_level_4_points_without_plan():
    with world(names=["Kass", "Nyala"]) as promoted:
        placed = _place("Airstrikes hit Kass and Nyala on Tuesday.", plan=False)
    assert placed.location_id == "l4-Nyala"
    assert [(s.name, s.location_id) for s in placed.other_sites] == [("Kass", "l4-Kass")]
    assert [p["name"] for p in promoted] == ["Nyala", "Kass"]


def test_a_place_in_another_state_is_not_an_other_site():
    with world(names=["Nyala", "Kutum"]):
        placed = _place("Fighters moved from Kutum to Nyala.")
    assert placed.resolved_name == "Nyala"
    assert placed.other_sites == () and placed.challenge is None


def test_the_nyala_test_signal_places_the_town_and_queues_the_camp():
    # Prod signal cmwkmsyb302lg27odm9wan1jf. The gazetteer has no "Dumayyah camp".
    text = "airstrikes reportedly target RSF positions around airport and Dumayyah camp in Nyala"
    with world(names=["Dumayyah camp", "Nyala"]):
        placed = _place(text)
    assert placed.resolved_name == "Nyala"
    assert [m.name for m in placed.misses] == ["Dumayyah camp"]


def test_a_bare_facility_word_takes_the_town_of_the_post():
    # Dev, 28 Nov 2026: the model returned "airport"; the gazetteer has "Nyala Airport".
    text = "airstrikes reportedly target RSF positions around airport and Dumayyah camp in Nyala"
    with world(names=["Nyala", "Dumayyah camp", "airport"]):
        placed = _place(text)
    assert placed.resolved_name == "Nyala"
    assert [s.name for s in placed.other_sites] == ["Nyala Airport"]
    assert [m.name for m in placed.misses] == ["Dumayyah camp"]


def test_a_bare_facility_word_with_no_town_stays_a_miss():
    with world(names=["airport"]):
        placed = _place("Shelling hit the airport overnight.")
    assert placed.placed_by is PlacedBy.SOURCE_KEPT and placed.other_sites == ()
    assert [m.name for m in placed.misses] == ["airport"]


def test_a_bare_facility_word_takes_the_town_the_text_links_it_to():
    # Greptile, PR #257: two towns; the text ties the airport to Beliel.
    from clear_pipeline.defs.signals.placement import _qualify_facilities
    text = "Shelling hit Nyala. The airport in Beliel was struck."
    spelled = [("Nyala", None), ("airport", None), ("Beliel", None)]
    assert _qualify_facilities(spelled, text=text)[1][0] == "Beliel Airport"


def test_a_bare_facility_word_with_two_towns_and_no_link_stays_bare():
    from clear_pipeline.defs.signals.placement import _qualify_facilities
    spelled = [("Nyala", None), ("airport", None), ("Beliel", None)]
    assert _qualify_facilities(spelled, text="Nyala and Beliel shelled; the airport was hit.")[1][0] == "airport"


# ── 6. No source point: both prompts, and the name must be in the text ─────


def _text_only(text: str, area: dict, names=(), plan=True, **kw):
    with world(area=area, names=names, **kw) as promoted:
        placed = place_signal("Report", text, "Sudan", country_code="sd", plan=plan)
    return placed, promoted


def test_without_a_source_point_the_other_places_in_the_state_are_other_sites():
    area = {"location_id": "sd-ndr", "place_name": "Kutum"}
    placed, _ = _text_only("Drone strikes on Kutum and Tawila.", area, names=["Kutum", "Tawila"])
    assert placed.resolved_name == "Kutum"
    assert [s.name for s in placed.other_sites] == ["Tawila"]


def test_without_a_source_point_a_place_outside_the_state_is_a_miss_not_a_site():
    area = {"location_id": "sd-ndr", "place_name": "Kutum"}
    placed, _ = _text_only("Drone strikes on Kutum, and earlier on Kass.", area, names=["Kutum", "Kass"])
    assert placed.other_sites == ()
    assert [(m.name, m.reason) for m in placed.misses] == [("Kass", "OUTSIDE_AREA")]


def test_a_place_the_text_does_not_name_is_not_kept():
    # The model answers "Kutum" for a post that only names the state.
    area = {"location_id": "sd-ndr", "place_name": "Kutum"}
    placed, promoted = _text_only("Drone strikes in North Darfur.", area, plan=False)
    assert placed.placed_by is PlacedBy.AREA_CHOSEN and placed.location_id == "sd-ndr"
    assert promoted == []


def test_with_a_source_point_a_named_place_must_be_in_the_text():
    with world(names=["Kass"]):
        placed = _place("Shelling reported near the airport.")
    assert placed.placed_by is PlacedBy.SOURCE_KEPT and placed.misses == ()


def test_an_arabic_post_counts_a_name_by_its_arabic_spelling():
    post = "قصف مدفعي على حي المطار في نيالا"
    with world(names=["Hai al-Matar"], arabic={"Hai al-Matar": "حي المطار"}):
        placed = _place(post)
    assert placed.resolved_name == "Hai al-Matar"


def test_an_arabic_post_without_the_name_drops_it():
    with world(names=["Kass"], arabic={}):
        placed = _place("قصف مدفعي في نيالا")
    assert placed.placed_by is PlacedBy.SOURCE_KEPT


def test_when_the_model_is_down_a_signal_with_coordinates_stays_at_them():
    with world(llm_fails=True):
        placed = _place("Shelling hit Hai al-Matar in Nyala.", plan=False)
    assert placed.placed_by is PlacedBy.SOURCE_KEPT and placed.location_id == "sd-source-point"


def test_when_the_model_is_down_a_text_only_signal_is_held():
    with world(llm_fails=True), pytest.raises(location.LLMUnavailableError):
        place_signal("Report", "Drone strikes on Kutum.", "Sudan", country_code="sd")


def test_a_district_record_with_no_clear_district_is_still_not_a_point():
    # clear-api has no district at Umm Badr's point (only the state).
    GAZETTEER["umm badr"] = [_hit("Umm Badr", 15.5, 26.5, fc="A", code="ADM2")]
    try:
        with world(names=["Umm Badr"]):
            placed = _place("Clashes in Umm Badr.", source=(15.4, 26.4))
        area = {"location_id": "sd-ndr", "place_name": "Umm Badr"}
        with world(area=area) as promoted:
            text_only = place_signal("Report", "Clashes in Umm Badr.", "Sudan", country_code="sd", plan=False)
    finally:
        del GAZETTEER["umm badr"]
    assert placed.placed_by is PlacedBy.SOURCE_KEPT and placed.planned_landmark is None
    assert text_only.placed_by is PlacedBy.AREA_CHOSEN and text_only.location_id == "sd-ndr"
    assert promoted == []


def test_an_arabic_spelling_finds_an_arabic_place_alias_and_goes_with_a_miss():
    # A person aliased the camp's Arabic spelling; the Latin name is unknown.
    GAZETTEER["معسكر دميه"] = [_hit("Dumayyah camp", 12.02, 24.92, alias="loc-dumayyah")]
    try:
        post = "غارات جوية على معسكر دميه وسوق كرري في نيالا"
        arabic = {"Dumayyah camp": "معسكر دميه", "Karari market": "سوق كرري"}
        with world(names=["Dumayyah camp", "Karari market"], arabic=arabic):
            placed = _place(post)
    finally:
        del GAZETTEER["معسكر دميه"]
    assert placed.placed_by is PlacedBy.ALIAS and placed.location_id == "loc-dumayyah"
    assert [(m.name, m.name_ar) for m in placed.misses] == [("Karari market", "سوق كرري")]


def test_when_the_point_cannot_be_created_the_source_point_stays():
    with world(names=["Hai al-Matar", "Kass"], promote_fails=True):
        placed = _place("Shelling hit Hai al-Matar in Nyala and Kass.", plan=False)
    assert placed.placed_by is PlacedBy.SOURCE_KEPT and placed.location_id == "sd-source-point"
    assert placed.other_sites == ()


def test_when_the_point_cannot_be_created_a_text_only_signal_keeps_the_area():
    area = {"location_id": "sd-ndr", "place_name": "Kutum"}
    with world(area=area, promote_fails=True):
        placed = place_signal("Report", "Drone strike on Kutum.", "Sudan", country_code="sd", plan=False)
    assert placed.placed_by is PlacedBy.AREA_CHOSEN and placed.location_id == "sd-ndr"


def test_a_country_wide_alias_in_another_state_proposes_a_challenge():
    # The alias for this Arabic spelling points at a camp in North Darfur.
    GAZETTEER["معسكر زمزم"] = [_hit("Zamzam camp", 13.5, 25.2, alias="loc-zamzam")]
    try:
        with world(names=["Zamzam camp"], arabic={"Zamzam camp": "معسكر زمزم"}):
            placed = _place("قصف على معسكر زمزم")
    finally:
        del GAZETTEER["معسكر زمزم"]
    assert placed.placed_by is PlacedBy.SOURCE_KEPT
    assert placed.challenge is not None and placed.challenge.name == "Zamzam camp"


# ── 10. A landmark is not a site (#1711) ────────────────────────────────────

from clear_pipeline.defs.signals.placement import only_a_landmark  # noqa: E402


@pytest.mark.parametrize("name, arabic, text, landmark", [
    ("El Obeid", None, "Troops in Sheikan locality, southwest of El Obeid, after clashes.", True),
    ("Damazin", None, "Fighting closer to Damazin. If the fighting near Damazin spreads", True),
    ("Nyala", None, "A village 40 km from Nyala was attacked.", True),
    ("Al Koma", "الكومة", "حفر ساتر ترابي شرقي مدينة الكومة بولاية شمال دارفور", True),
    ("Bau", None, "Fighters overran Bau locality headquarters.", False),
    ("Abu Qalb", None, "3,000 people displaced from Abu Qalb area.", False),
    ("El Fasher", None, "Shelling hit El Fasher. Karnoi lies northwest of El Fasher.", False),
    ("Kutum", None, "Report from the region.", False),
])
def test_a_name_written_only_as_a_landmark(name, arabic, text, landmark):
    assert only_a_landmark(name, arabic, text) is landmark


def test_without_a_source_point_a_landmark_is_not_an_other_site():
    area = {"location_id": "sd-ndr", "place_name": "Kutum"}
    text = "Drone strike on Kutum, 60 km northwest of Tawila."
    with world(names=["Kutum", "Tawila"], area=area):
        placed = place_signal("Report", text, "Sudan", country_code="sd", plan=True)
    assert placed.resolved_name == "Kutum"
    assert [s.name for s in placed.other_sites] == []


def test_a_site_and_a_landmark_in_different_spellings_keep_the_site():
    # Greptile, PR #256: "Nyalla" is the site, "Nyala" only a landmark.
    assert only_a_landmark("Nyala", None, "Shelling hit Nyalla. A camp 40 km from Nyala was attacked.") is False


def test_without_a_source_point_a_landmark_chosen_by_the_model_keeps_the_area():
    # Greptile, PR #256: the location prompt picks the landmark as the place.
    area = {"location_id": "sd-ndr", "place_name": "Kutum"}
    with world(area=area):
        placed = place_signal("Report", "A village 40 km from Kutum was attacked.", "Sudan", country_code="sd", plan=True)
    assert placed.placed_by is PlacedBy.AREA_CHOSEN and placed.planned_landmark is None

# ── 9. A source point that stands for a whole area (#1710) ──────────────────

#: A vendor's point for "South Darfur" as a whole, inside Nyala district.
AREA_POINT = (12.3, 25.2)


@contextmanager
def area_point_listed():
    with patch.dict("clear_pipeline.defs.signals.area_points.AREA_POINTS", {AREA_POINT: "South Darfur state"}):
        yield


def test_an_area_point_is_not_kept_and_the_text_decides():
    area = {"location_id": "sd-ndr", "place_name": "Kutum"}
    with area_point_listed(), world(area=area):
        placed = _place("Drone strike on Kutum.", source=AREA_POINT)
    assert placed.placed_by is PlacedBy.POINT and placed.resolved_name == "Kutum"
    assert placed.challenge is None


def test_an_area_point_with_no_place_in_the_text_goes_to_its_state():
    with area_point_listed(), world(area=None):
        placed = _place("Fuel prices rose again across the state.", source=AREA_POINT, plan=False)
    assert placed.placed_by is PlacedBy.AREA_CHOSEN and placed.location_id == "sd-sdr"


def test_when_the_model_is_down_an_area_point_drains_at_its_state():
    with area_point_listed(), world(llm_fails=True):
        placed = _place("Shelling hit Hai al-Matar in Nyala.", source=AREA_POINT, plan=False)
    assert placed.placed_by is PlacedBy.AREA_CHOSEN and placed.location_id == "sd-sdr"


def test_a_point_next_to_an_area_point_is_still_a_place():
    with area_point_listed(), world(names=[]):
        placed = _place("Gunfire heard overnight.", source=(12.31, 25.2))
    assert placed.placed_by is PlacedBy.SOURCE_KEPT


def test_an_area_point_keeps_its_known_state_when_clear_api_fails_later():
    # The state was found; the text lookup then fails on clear-api (Greptile, PR #255).
    calls = {"n": 0}

    def flaky(lat, lng):
        calls["n"] += 1
        if calls["n"] > 1:
            raise clear_api.ClearApiError("clear-api down")
        return _location_placement(lat, lng)

    with area_point_listed(), world(llm_fails=True), patch.object(clear_api, "location_placement", side_effect=flaky):
        placed = _place("Shelling hit Hai al-Matar in Nyala.", source=AREA_POINT, plan=False)
    assert placed.placed_by is PlacedBy.AREA_CHOSEN and placed.location_id == "sd-sdr"


# ── 10. A district's town named as the district (#1718) ──────────────────────
# Beliel town carries the name of Beliel district. A post can name the town
# ("shelling in Beliel"), or name the district as context ("Um Lubana, Beliel",
# "Beliel locality"). Only the first is a pin on the town.

#: Inside Beliel district, about 60 km from Beliel town.
IN_BELIEL = (12.4, 25.9)


def test_a_districts_town_named_as_context_does_not_move_the_source_point():
    # ACLED: "Battles in Bleng (Al Kurmuk)". The village is not in the gazetteer.
    with world(names=["Um Lubana", "Beliel"]):
        placed = _place("Battles in Um Lubana, Beliel.", source=IN_BELIEL)
    assert placed.placed_by is PlacedBy.SOURCE_KEPT and placed.location_id == "sd-source-point"
    assert placed.planned_landmark is None and placed.challenge is None
    assert [m.name for m in placed.misses] == ["Um Lubana"]


def test_a_districts_town_named_alone_still_refines_the_source_point():
    with world(names=["Beliel"]):
        placed = _place("Shelling in Beliel.", source=IN_BELIEL)
    assert placed.placed_by is PlacedBy.POINT and placed.resolved_name == "Beliel"


def test_a_districts_town_marked_as_a_locality_does_not_move_the_source_point():
    with world(names=["Beliel"]):
        placed = _place("Clashes in Beliel locality.", source=IN_BELIEL)
    assert placed.placed_by is PlacedBy.SOURCE_KEPT and placed.planned_landmark is None


def test_a_districts_town_next_to_the_source_point_is_kept():
    # The source is at the town: the town is the place, whatever else the text names.
    with world(names=["Um Lubana", "Beliel"]):
        placed = _place("Battles in Um Lubana, Beliel.", source=(11.91, 25.61))
    assert placed.placed_by is PlacedBy.POINT and placed.resolved_name == "Beliel"


def test_a_districts_town_in_another_district_than_the_source_still_wins():
    # The source is in Nyala district: Beliel is not its context (D-0283 stands).
    with world(names=["Um Lubana", "Beliel"]):
        placed = _place("Battles in Um Lubana, Beliel.")
    assert placed.placed_by is PlacedBy.POINT and placed.resolved_name == "Beliel"


def test_without_a_source_point_a_locality_gives_the_district_not_its_town():
    area = {"location_id": "sd-sdr", "place_name": "Beliel"}
    with world(area=area) as promoted:
        placed = place_signal("Report", "Arrests reported in Beliel locality.", "Sudan", country_code="sd", plan=False)
    assert placed.placed_by is PlacedBy.DISTRICT_KEPT and placed.location_id == "sd-sdr-beliel"
    assert placed.planned_landmark is None and promoted == []


def test_the_town_a_locality_stands_for_is_not_an_other_site_of_it():
    # The place-names prompt lists the town again, in the same or another spelling.
    area = {"location_id": "sd-sdr", "place_name": "Beliel"}
    with world(area=area, names=["Beliel", "Bielel", "Kass"]):
        placed = place_signal("Report", "Arrests in Beliel locality (Bielel) and in Kass.", "Sudan",
                              country_code="sd", plan=True)
    assert placed.placed_by is PlacedBy.DISTRICT_KEPT
    assert [s.name for s in placed.other_sites] == ["Kass"]


def test_without_a_source_point_another_locality_is_not_an_other_site():
    # Greptile, PR #258: the second locality must not become a pin on its town.
    area = {"location_id": "sd-sdr", "place_name": "Beliel"}
    with world(area=area, names=["Beliel", "Nyala", "Kass"]):
        placed = place_signal("Report", "Arrests in Beliel locality, Nyala locality and Kass.", "Sudan",
                              country_code="sd", plan=True)
    assert placed.placed_by is PlacedBy.DISTRICT_KEPT and placed.location_id == "sd-sdr-beliel"
    assert [s.name for s in placed.other_sites] == ["Kass"]


def test_with_a_source_point_a_locality_is_not_an_other_site():
    with world(names=["Hai al-Matar", "Beliel"]):
        placed = _place("Shelling hit Hai al-Matar. The displaced went to Beliel locality.")
    assert placed.resolved_name == "Hai al-Matar" and placed.other_sites == ()
    with world(names=["Hai al-Matar", "Beliel"]):
        placed = _place("Shelling hit Hai al-Matar and Beliel.")
    assert [s.name for s in placed.other_sites] == ["Beliel"]


def test_without_a_source_point_a_town_with_its_districts_name_is_still_a_point():
    area = {"location_id": "sd-sdr", "place_name": "Beliel"}
    with world(area=area):
        placed = place_signal("Report", "Arrests reported in Beliel town.", "Sudan", country_code="sd", plan=True)
    assert placed.placed_by is PlacedBy.POINT and placed.resolved_name == "Beliel"


@pytest.mark.parametrize("text, placed_by", [
    ("اكتظاظ أقسام الشرطة في محلية بليل بولاية جنوب دارفور", PlacedBy.DISTRICT_KEPT),
    ("اكتظاظ أقسام الشرطة بمحلية بليل", PlacedBy.DISTRICT_KEPT),
    ("اكتظاظ أقسام الشرطة في مدينة بليل", PlacedBy.ALIAS),
    # Both words: the post is about the town too.
    ("نزوح من محلية بليل. القصف طال بلدة بليل", PlacedBy.ALIAS),
])
def test_an_arabic_post_tells_the_locality_from_the_town(text, placed_by):
    # A seeded town alias (clear #1709): the Arabic spelling points at the town.
    GAZETTEER["بليل"] = [_hit("Beliel", 11.9, 25.6, alias="loc-beliel-town")]
    try:
        area = {"location_id": "sd-sdr", "place_name": "Beliel"}
        with world(area=area, arabic={"Beliel": "بليل"}):
            placed = place_signal("Report", text, "Sudan", country_code="sd", plan=True)
    finally:
        del GAZETTEER["بليل"]
    assert placed.placed_by is placed_by
    if placed_by is PlacedBy.DISTRICT_KEPT:
        assert placed.location_id == "sd-sdr-beliel"


# ── 10. Area names and Arabic spellings (dev, 28 Nov 2026) ─────────────────


def test_a_source_label_that_names_a_state_makes_its_point_an_area():
    # Dataminr's "South Kordofan, Sudan" at a point not in AREA_POINTS.
    with world(area=None):
        placed = place_signal("Report", "Eight fire hotspots detected.", "Sudan", country_code="sd",
                              source_point=(12.3, 25.2), source_location_id="sd-source-point",
                              source_name="South Darfur, Sudan", plan=False)
    assert placed.placed_by is PlacedBy.AREA_CHOSEN and placed.location_id == "sd-sdr"


def test_a_source_label_that_names_a_town_keeps_its_point():
    with world(names=[]):
        placed = place_signal("Report", "Gunfire heard overnight.", "Sudan", country_code="sd",
                              source_point=SOURCE, source_location_id="sd-source-point",
                              source_name="Nyala, Sudan", plan=True)
    assert placed.placed_by is PlacedBy.SOURCE_KEPT


def test_without_a_source_point_a_region_named_in_the_text_is_not_a_point():
    area = {"location_id": "sd-ndr", "place_name": "Darfur"}
    with patch.dict(GAZETTEER, {"darfur": [_hit("Darfur", 13.8, 25.0)]}):
        placed, promoted = _text_only("Militia leaders killed. #Darfur", area, plan=False)
    assert placed.placed_by is PlacedBy.AREA_CHOSEN and placed.location_id == "sd-ndr"
    assert promoted == []


def test_without_a_source_point_a_town_the_post_does_not_spell_is_not_a_point():
    # The post's كيكل is a commander; the model wrote it "Keilak", a real town (كيلك).
    area = {"location_id": "sd-ndr", "place_name": "Keilak"}
    post = "قوات تنشر مشاهد من داخل القرية 11 بعد طرد كيكل وقواته"
    with patch.dict(GAZETTEER, {"keilak": [_hit("Keilak", 14.0, 25.5)]}):
        placed, promoted = _text_only(post, area, arabic={"Keilak": "كيكل"}, plan=False)
    assert placed.placed_by is PlacedBy.AREA_CHOSEN and placed.location_id == "sd-ndr"
    assert promoted == []


def test_without_a_source_point_a_town_the_post_spells_is_still_a_point():
    area = {"location_id": "sd-ndr", "place_name": "Kutum"}
    placed, _ = _text_only("قصف بالمسيرات على مدينة كتم", area, arabic={"Kutum": "كتم"})
    assert placed.placed_by is PlacedBy.POINT and placed.resolved_name == "Kutum"


@pytest.mark.parametrize(("latin", "arabic", "agree"), [
    ("Keilak", "كيكل", False),
    ("Keilak", "كيلك", True),
    ("Nyala", "نيالا", True),
    ("El Fasher", "الفاشر", True),
    ("Kadugli", "كادقلي", True),
    ("Port Sudan", "بورتسودان", True),
    ("Ed Damazine", "الدمازين", True),
    ("Dumayyah camp", "معسكر الضمية", True),
    ("Hai al-Matar", "حي المطار", True),
])
def test_spellings_agree(latin, arabic, agree):
    from clear_pipeline.defs.signals.spelling import spellings_agree

    assert spellings_agree(latin, arabic) is agree


@pytest.mark.parametrize(("name", "area"), [
    ("South Kordofan, Sudan", True), ("Kordofan", True), ("كردفان", True), ("blue-nile", True),
    ("Khartoum, Sudan", False), ("Nyala", False), (None, False),
])
def test_is_area_name(name, area):
    from clear_pipeline.defs.signals.area_points import is_area_name

    assert is_area_name(name, "sd") is area


def test_a_name_the_post_does_not_spell_is_not_an_other_site_either():
    # Greptile, PR #262: the named-places prompt also returns "Keilak" for كيكل.
    area = {"location_id": "sd-ndr", "place_name": "Keilak"}
    post = "قوات تنشر مشاهد من داخل القرية 11 بعد طرد كيكل وقواته"
    with patch.dict(GAZETTEER, {"keilak": [_hit("Keilak", 14.0, 25.5)]}):
        placed, promoted = _text_only(post, area, names=["Keilak"], arabic={"Keilak": "كيكل"}, plan=False)
    assert placed.other_sites == () and promoted == []


def test_a_region_is_not_an_other_site_either():
    area = {"location_id": "sd-ndr", "place_name": "Darfur"}
    with patch.dict(GAZETTEER, {"darfur": [_hit("Darfur", 13.8, 25.0)]}):
        placed, promoted = _text_only("Militia leaders killed. #Darfur", area, names=["Darfur"], plan=False)
    assert placed.other_sites == () and promoted == []


# ── A text-only signal left at its state takes its first site ────────────────

from clear_pipeline.defs.signals.placement import _first_site_over_a_state  # noqa: E402
from clear_pipeline.providers.location import OtherSite, Placement, PlannedLandmark  # noqa: E402


def _at_state(*sites, state="sd-ndr", location_type="general", placed_by=PlacedBy.AREA_CHOSEN):
    return Placement(location_id=state, placed_by=placed_by, area_id=state,
                     other_sites=tuple(sites), location_type=location_type)


KUTUM_SITE = OtherSite(name="كتم", location_id="loc-kutum")
TAWILA_SITE = OtherSite(name="Tawila", planned_landmark=PlannedLandmark(
    name="Tawila", lat=13.5, lng=24.9, kind="town", area_id="sd-ndr"))


def test_a_state_takes_the_first_site_as_its_location():
    # Dev, 29 Nov 2026: "families reached Kurma from Kutum" stayed at North
    # Darfur with Kutum recorded as a site.
    with world():
        placed = _first_site_over_a_state(_at_state(KUTUM_SITE, TAWILA_SITE), "Sudan", "sd")
    assert (placed.location_id, placed.placed_by, placed.resolved_name) == ("loc-kutum", PlacedBy.ALIAS, "كتم")
    assert placed.other_sites == (TAWILA_SITE,)


def test_a_planned_site_becomes_the_planned_location():
    with world():
        placed = _first_site_over_a_state(_at_state(TAWILA_SITE), "Sudan", "sd")
    assert placed.placed_by is PlacedBy.POINT and placed.planned_landmark == TAWILA_SITE.planned_landmark
    assert placed.location_id.startswith(location.PLANNED_POINT_PREFIX) and placed.other_sites == ()


@pytest.mark.parametrize("placement", [
    _at_state(KUTUM_SITE, location_type="displacement"),       # pinned to its origin
    _at_state(KUTUM_SITE, state="sd-ndr-fasher"),              # already a district
    _at_state(KUTUM_SITE, placed_by=PlacedBy.DISTRICT_KEPT),   # not left at the area
    _at_state(),                                               # no site
], ids=["displacement", "district", "district-kept", "no-site"])
def test_the_location_stays_when_the_rule_does_not_apply(placement):
    with world():
        assert _first_site_over_a_state(placement, "Sudan", "sd") is placement


def test_a_site_that_is_a_states_name_does_not_become_the_location():
    # "حدود القضارف": the borders of the state, not its capital.
    GAZETTEER["جنوب دارفور"] = [_hit("South Darfur", 12.0, 25.0, fc="A", code="ADM1")]
    try:
        for site in (OtherSite(name="North Darfur", location_id="loc-x"),
                     OtherSite(name="جنوب دارفور", location_id="loc-y")):
            with world():
                placement = _at_state(site)
                assert _first_site_over_a_state(placement, "Sudan", "sd") is placement
    finally:
        del GAZETTEER["جنوب دارفور"]


def test_a_site_after_a_states_name_still_becomes_the_location():
    # Greptile, PR #263: a state's name first must not hide the camp after it.
    state_site = OtherSite(name="North Darfur", location_id="loc-x")
    with world():
        placed = _first_site_over_a_state(_at_state(state_site, KUTUM_SITE, TAWILA_SITE), "Sudan", "sd")
    assert (placed.location_id, placed.placed_by) == ("loc-kutum", PlacedBy.ALIAS)
    assert placed.other_sites == (state_site, TAWILA_SITE)


def test_a_failed_state_name_lookup_keeps_the_state():
    with world(), patch.object(clear_api, "resolve_gazetteer_location", side_effect=RuntimeError("down")):
        placement = _at_state(KUTUM_SITE)
        assert _first_site_over_a_state(placement, "Sudan", "sd") is placement


@pytest.mark.parametrize("names_area", [True, False])
def test_a_range_found_as_a_peak_inside_the_state_is_not_a_site(names_area):
    # Greptile, PR #263: "Jabal Marrah" inside the state finds a peak, but the
    # name is the range's (the country-wide match). The locator refuses it;
    # the sites step must too, or the promotion pins a range-wide report.
    GAZETTEER["jabal marrah"] = [_hit("Jabal Marrah", 14.0, 25.0, fc="T", code="PK")]
    area = {"location_id": "sd-ndr", "place_name": "Jabal Marrah"}
    try:
        with (
            world(area=area, names=["Jabal Marrah"]),
            patch.object(location, "gazetteer_names_area", return_value=True),
            patch.object(geoparser, "gazetteer_names_area", return_value=names_area),
        ):
            placed = place_signal("Report", "Fighting across Jabal Marrah.", "Sudan", country_code="sd", plan=True)
    finally:
        del GAZETTEER["jabal marrah"]
    if names_area:
        assert (placed.location_id, placed.placed_by, placed.other_sites) == ("sd-ndr", PlacedBy.AREA_CHOSEN, ())
    else:
        # Without the check the peak would be a site, and so the location.
        assert placed.placed_by is PlacedBy.POINT and placed.resolved_name == "Jabal Marrah"


def test_an_arabic_post_keeps_its_airport_as_an_other_site():
    # Greptile, PR #262: "airport" / المطار becomes "Nyala Airport", which is
    # not a spelling of المطار; a facility word is a translation.
    area = {"location_id": "sd-sdr", "place_name": "Nyala"}
    post = "قصف بالمسيرات على المطار في نيالا"
    placed, _ = _text_only(post, area, names=["Nyala", "airport"],
                           arabic={"Nyala": "نيالا", "airport": "المطار"})
    assert placed.resolved_name == "Nyala"
    assert [s.name for s in placed.other_sites] == ["Nyala Airport"]


def test_an_arabic_post_with_a_bare_airport_and_no_town_link_gets_no_airport():
    # Greptile, PR #264: two towns, no link: "airport" stays bare and must
    # not take whatever airport the state holds.
    area = {"location_id": "sd-sdr", "place_name": "Nyala"}
    post = "قصف على المطار وعلى نيالا وكاس"
    real = geoparser.geocode_place_name

    def geocode(name, **kw):
        # An external geocoder that answers a bare "airport" with an airport in the state.
        if name.casefold() == "airport":
            return geoparser.GeoparseResult(
                candidate=name, kind="landmark", field="body", lat=12.054, lng=24.956, country_code="sd",
                osm_class="aeroway", osm_type="aerodrome", importance=0.4, display_name="Nyala Airport", raw={},
            )
        return real(name, **kw)

    with patch.object(geoparser, "geocode_place_name", side_effect=geocode):
        placed, _ = _text_only(post, area, names=["Nyala", "Kass", "airport"],
                               arabic={"Nyala": "نيالا", "Kass": "كاس", "airport": "المطار"})
    assert "Nyala Airport" not in [s.name for s in placed.other_sites]
    assert "airport" not in [s.name for s in placed.other_sites]
