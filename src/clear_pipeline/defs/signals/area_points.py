"""Source points that stand for a whole area, not a place (#1710).

Dataminr gives one fixed point for each place it recognises. For a city
(Khartoum, Kassala) that point is the city. For a state or a region ("Blue
Nile", "Kordofan") it is a point somewhere in that area, the same for every
signal about it. Kept as a source point, it puts a pin where nothing happened.

``place_signal`` treats a point in this list as no point: the text decides,
inside the state that holds the point, and the state is the fallback.

How the list was made (clear-grouping-lab day files, 20 Oct to 22 Nov 2026):
count Dataminr signals per exact point, read the titles of each point used
four or more times, and keep the points whose signals are about a state or
region, not one place. City points stay out of the list. Re-run it when a new
country joins the flow, or when a new area point shows up in many signals.
"""

from __future__ import annotations

#: (lat, lng) -> the area the point stands for. Signals 20 Oct-22 Nov 2026.
AREA_POINTS: dict[tuple[float, float], str] = {
    (14.4275, 33.2588): "Al Jazirah state (22 signals)",
    (11.586, 34.1532): "Blue Nile state (20)",
    (9.8386, 28.4864): "Abyei area (19)",
    (11.6453, 28.2994): "West Kordofan state (16)",
    (13.0833, 30.35): "Kordofan region (8)",
    (13.0317, 33.975): "Sennar state (7)",
    (15.1706, 29.4179): "North Kordofan state (6)",
    (13.2404, 32.5373): "White Nile state (5)",
    (11.0365, 30.8958): "South Kordofan state (5)",
    (14.3783, 24.9042): "Darfur region (5)",
    (12.7505, 35.5305): "Blue Nile River (4)",
}

#: How close a source point must be to a listed point to count as it, in
#: degrees (about 11 m). Dataminr repeats its points to four decimals.
_TOLERANCE = 1e-4


def area_of_point(lat: float, lng: float) -> str | None:
    """The area a source point stands for, or None for a real place."""
    for (a_lat, a_lng), area in AREA_POINTS.items():
        if abs(lat - a_lat) <= _TOLERANCE and abs(lng - a_lng) <= _TOLERANCE:
            return area
    return None
