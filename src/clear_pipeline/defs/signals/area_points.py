from __future__ import annotations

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

_TOLERANCE = 1e-4


AREA_NAMES: dict[str, frozenset[str]] = {
    "sd": frozenset({
        "Kordofan", "Darfur", "Bahr Al Arab",
        "North Kordofan", "South Kordofan", "West Kordofan",
        "North Darfur", "South Darfur", "East Darfur", "West Darfur", "Central Darfur",
        "Blue Nile", "White Nile", "River Nile", "Red Sea", "Northern",
        "Gezira", "Al Jazirah", "Al Gezira",
        "كردفان", "دارفور", "شمال كردفان", "جنوب كردفان", "غرب كردفان",
        "شمال دارفور", "جنوب دارفور", "شرق دارفور", "غرب دارفور", "وسط دارفور",
        "النيل الأزرق", "النيل الابيض", "النيل الأبيض", "نهر النيل", "البحر الأحمر", "الجزيرة",
    }),
}


def _name_key(name: str) -> str:
    return " ".join(name.replace("-", " ").casefold().split())


_AREA_KEYS = {cc: {_name_key(n) for n in names} for cc, names in AREA_NAMES.items()}


def is_area_name(name: str | None, country_code: str | None) -> bool:
    if not name or not country_code:
        return False
    first = name.split(",")[0]
    return _name_key(first) in _AREA_KEYS.get(country_code.lower(), set())


def area_of_point(lat: float, lng: float) -> str | None:
    for (a_lat, a_lng), area in AREA_POINTS.items():
        if abs(lat - a_lat) <= _TOLERANCE and abs(lng - a_lng) <= _TOLERANCE:
            return area
    return None
