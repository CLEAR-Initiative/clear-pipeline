---
status: staging
date: 2026-12-22
---

# An unresolved place name is filed under a country clear-api accepts

`_miss` built the `areaLocationId` it sends to `recordUnresolvedPlaceName` as
`area.state_id or area.country_id or ""`, and sent it with the Signal's
`country_code`. Nothing checked that the two agreed.

They come from different sources, and that is the bug. `country_code` comes
from `geoparser.country_from_coords`, which tests the coordinate against a
**bounding box**. `area` comes from `clear_api.location_placement`, which tests
it against the real **polygons**. Near a border the two disagree: the Adikong
coordinate is inside Sudan's bounding box and inside Chad's polygon.

clear-api derives the area's country itself, from the admin-0 ancestor's
`p_code` (`stateOfArea`), and refuses a pair that does not match. Both
refusals have been seen on dev:

| Date | Dagster run | clear-api's refusal |
|---|---|---|
| 22 Dec 2026 | `09ad9fe9-089b-40df-985a-c24f34b90a01` | areaLocationId is in TCD, not in SD. |
| 16 Dec 2026 | `4b3f33d8-de52-40f9-8fc4-dc662ae1dc97` | areaLocationId is not a known location. |

The second is the `or ""` branch: an empty string is not a location. Each run
succeeded. The only trace was one warning, two ERROR log lines and two
GlitchTip issues, and the place name was lost either way.

Ticket: [clear #2237](https://www.exponential.im/w/clear/products/clear/tickets/2237).

## The decision

`_miss` resolves the area it sends, rather than trusting the one the
coordinate gave:

1. Use the point's state or country when that area's admin-0 ancestor carries
   the declared country's code.
2. Otherwise fall back to the declared country's own admin-0 location id. The
   place name still reaches the queue, filed at country level with no state.
3. Send nothing, and log, when neither is available.

The code the pipeline compares is the same `p_code`, uppercased, that
`stateOfArea` compares. Mirroring clear-api's rule rather than inventing a
second one is deliberate. `p_code` is inconsistent across countries: Sudan is
`SD` and Chad is `TCD`. Any independent notion of "the area's country" would
therefore disagree with the only one that decides whether the call
succeeds.

## The rules

- **The guard fails open.** When a location's admin-0 ancestor carries no
  `p_code`, the pipeline cannot tell which country the area is in, so it sends
  the area unchanged. Dropping the place name on missing reference data would
  be a silent regression. The first version of this change did exactly that,
  and it broke eight tests in `test_place_signal.py`, whose fixtures carry no
  `p_code`. Only a positively identified mismatch redirects the write.
- **A country-level area is valid input.** `recordUnresolvedPlaceName` reads
  the area with `stateOfArea`, and the row's unique key
  `(country_code, name_norm, state_location_id)` accepts a null state. So the
  fallback keeps the name in the queue instead of dropping it.
- **An empty `areaLocationId` is never sent.** It cannot succeed.
- **`pCode` is now read from clear-api.** The pipeline's `locations` query
  selects it, because without it there is nothing to compare.

## What this does not do

- **It does not fix the cause.** The coordinate is still filed under the wrong
  country. That is clear #2236, which moves a border coordinate into the
  country its source declared. This ticket is the guard that holds when the
  cause returns in another form. It also covers the 16 December refusal, where
  there was no area at all and no coordinate to move.
- **It does not change the other two `GeocodeMiss` call sites.** Those are in
  `providers/location.py`, where the area and the country code are both
  resolved from the Signal's declared country name, so they already agree.
- **It does not change the log level.** An ERROR line on a successful run is
  wanted: it is how the team learns of a refusal at all.
