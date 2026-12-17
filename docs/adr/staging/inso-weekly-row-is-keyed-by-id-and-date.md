---
status: staging
date: 2026-12-17
---

# A row of INSO's weekly list is keyed by its ID and its date, and is refused on its own

The `externalId` of a weekly row is `inso:weekly:<ID>:<date>`. We have one
weekly file, so we do not know whether INSO gives an ID again to another
incident. With the ID alone, a reused ID would overwrite the Signal of the first
incident. With the date in the key, both stay. The cost: when INSO corrects the
date of a row, the row becomes a second Signal. Silver sends one GlitchTip
warning per file when a known ID comes back with another date. The warning gives
counts only. It tells us when to review this key.

Code copies the date, the coordinates, the ID and the narrative from the file.
One LLM call per row reads the narrative alone, so a row cannot take a figure
from another row.

A casualty figure that the narrative does not state is left empty, and the
Signal is kept.

A row is refused on its own, and the other rows become Signals, when:

- it has no usable date, coordinates, narrative or ID;
- the LLM answer is empty, cut off, invalid, or has an unknown incident type;
- a known Signal, from gold or from the same run, has the same ID and date but
  another narrative or other coordinates. The first one stays.

The quarantine copy is the whole email, because a replay needs the Excel file.
Its sidecar lists each refused row with its reason under `refusedRows`, by its
row number in the sheet. For a clash, the reason names the known Signal, its row
and its email date, and gives both points when the coordinates differ. The logs
name the row numbers only. A replay calls the LLM only for the rows that have no
valid answer. The copy leaves quarantine when no row is refused. A clash or an
unusable cell does not change on a replay, so a person must decide on it.

The whole email is quarantined only when no row can be read: the Excel file is
missing or unreadable, or a column is missing. A network or provider error
still fails the run, so the next poll retries it.

A weekly Signal has no `countryIds`. Its coordinates locate it, as for ACLED.

Source: `src/clear_pipeline/defs/gx_pipeline/inso_weekly.py` (`read_excel`,
`read_narratives`, `silver_batch`);
`src/clear_pipeline/defs/gx_pipeline/sources.py` (`InsoGXSource.extract`,
`resume`, `to_silver_batch`); `src/clear_pipeline/defs/gx_pipeline/factory.py`
(`_extract`, `_silver`, `_hold_reason`)
