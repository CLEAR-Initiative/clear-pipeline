---
status: staging
date: 2026-12-07
---

# Placement never gives a signal a finer place than its evidence supports

When the evidence names an area, not a place, `place_signal` keeps the area
and does not pin a point. Five cases follow this rule.

- **An area point is no point (#1710).** A Dataminr point for a state or
  region is a fixed point somewhere in that area, the same for every signal.
  A point in `AREA_POINTS`, or a source name in `AREA_NAMES` (Dataminr moves
  its point for an area from time to time), is dropped. The text decides,
  inside the state that holds the point, and the state is the fallback. The
  same names in a post's text are no point either ("Kordofan" is three
  states).
- **A district record is the district (D-0288).** A GeoNames class A record
  has the centre of a district as its point. A point planned from one becomes
  the district that holds it, with no point, or the state when no district
  holds it. The point stands when the check cannot run.
- **A locality-marked name is the district (#1718).** A town that carries its
  district's name is no finer than the source when the text marks the name as
  a locality ("arrests in Beliel locality"). The two paths differ:
  - With source coordinates, the town is also dropped when the text names a
    place no lookup found. In both cases only a town in the source's district
    and more than `DISTRICT_TOWN_NEAR_KM` (10 km) from the source point is
    dropped. A town's point is its centre: 10 km covers a city (the Nyala test
    signal's source is 6 km from Nyala's point), and the #1718 cases were 18
    to 80 km away.
  - Without source coordinates, the locality marking alone decides, with no
    distance test. The point stands when the check cannot run.
- **A place counts only when the text names it (D-0282).** Either each word
  of the Latin name is in the text, up to spelling and a leading article, or
  the post gives an Arabic spelling of the name.
- **A landmark is no site (#1711).** A name the text gives only as a landmark
  ("southwest of El Obeid") is left out, since nothing happened there.

A spelling disagreement keeps the area, never a wrong pin. The model writes
Arabic names in Latin letters, and a wrong transliteration can hit a real
place with another name (the post's Keikal came back as the GeoNames town
"Keilak"). `spellings_agree` compares the consonants in order, in classes of
the usual Latin spellings of each Arabic letter. On GeoNames' 188 Sudan
populated places it disagrees on 11, nearly all translations or GeoNames
errors.

Open question: the `AREA_POINTS` list was built from clear-grouping-lab day
files (20 Oct to 22 Nov 2026) and must be re-run when a country joins the
flow or a new area point shows up in many signals. Nothing in the code does
that. Who owns it?

Source: origin/dev `defs/signals/area_points.py:1-22`, `placement.py:85-86`,
`:165-167`, `:359-363`, `:713-715`, `:742-745`, `:803-806`, `:917-922`,
`:940-942` and `spelling.py:1-17`. Applied at HEAD in
`src/clear_pipeline/defs/signals/placement.py:76-80` and `:101`
(area point), `:356-371` and `:543-565` (district record), `:266-274`,
`:566` and `:595-632` (locality), `:706-731` (text names the place), `:746`
(landmark),
`:415-418` (spelling), and `spelling.py:62`, `area_points.py:40-52`.
