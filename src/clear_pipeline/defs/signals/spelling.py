from __future__ import annotations

import re
import unicodedata

_ARABIC = {
    "ب": "B", "پ": "B", "ت": "T", "ث": "T", "ط": "T", "ٹ": "T", "ج": "K", "غ": "K", "گ": "K", "ګ": "K",
    "خ": "K", "ق": "K", "ك": "K", "ح": "", "ه": "", "ة": "", "ھ": "", "ہ": "", "ع": "",
    "د": "D", "ذ": "D", "ض": "D", "ڈ": "D", "ډ": "D", "ر": "R", "ز": "Z", "ظ": "Z",
    "س": "S", "ش": "S", "ص": "S", "چ": "S", "ف": "F", "ڤ": "F", "ل": "L", "م": "M", "ن": "N", "ں": "N",
}
_ARABIC_ARTICLE = re.compile(r"^(?:ال|أل)")

_LATIN = (
    ("sh", "S"), ("kh", "K"), ("gh", "K"), ("th", "T"), ("dh", "D"), ("ch", "S"), ("ph", "F"),
    ("b", "B"), ("p", "B"), ("t", "T"), ("j", "K"), ("g", "K"), ("d", "D"), ("r", "R"), ("z", "Z"),
    ("s", "S"), ("c", "K"), ("f", "F"), ("v", "F"), ("q", "K"), ("k", "K"), ("x", "K"),
    ("l", "L"), ("m", "M"), ("n", "N"),
)
_LATIN_ARTICLE = r"(?:al|el|ad|ed|an|en|ar|er|as|es|ash|esh|at|et|az|ez|ag|eg)"


def _squeeze(skeleton: str) -> str:
    return re.sub(r"(.)\1+", r"\1", skeleton)


def arabic_skeleton(name: str) -> str:
    words = [_ARABIC_ARTICLE.sub("", w) for w in name.split()]
    return _squeeze("".join(_ARABIC.get(ch, "") for w in words for ch in w))


def latin_skeleton(name: str) -> str:
    ascii_name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().casefold()
    words = [
        re.sub(rf"^{_LATIN_ARTICLE}[-']", "", w)
        for w in re.split(r"\s+", ascii_name)
        if w and not re.fullmatch(_LATIN_ARTICLE, w)
    ]
    out = []
    for word in words:
        i = 0
        while i < len(word):
            for spelling, cls in _LATIN:
                if word.startswith(spelling, i):
                    out.append(cls)
                    i += len(spelling)
                    break
            else:
                i += 1
    return _squeeze("".join(out))


def _distance(a: str, b: str) -> int:
    row = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        prev, row[0] = row[0], i
        for j, cb in enumerate(b, 1):
            prev, row[j] = row[j], min(row[j] + 1, row[j - 1] + 1, prev + (ca != cb))
    return row[-1]


def spellings_agree(latin: str, arabic: str) -> bool:
    a, lat = arabic_skeleton(arabic), latin_skeleton(latin)
    if not a or not lat or a == lat:
        return True
    if len(a) >= 3 and (a in lat or lat in a):
        return True
    if min(len(a), len(lat)) >= 4 and _distance(a, lat) <= 1:
        return True
    words = [latin_skeleton(w) for w in latin.split()]
    return len(words) > 1 and any(len(w) >= 2 and w in a for w in words)
