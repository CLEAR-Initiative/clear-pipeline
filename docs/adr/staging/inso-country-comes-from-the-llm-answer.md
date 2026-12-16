---
status: staging
date: 2026-12-16
---

# INSO's country comes from the LLM answer, and the drain reads it from the Signal

One LLM call reads the whole INSO email, because INSO changes its layout and a
parser of section labels then refuses every email. The country is part of that
answer, so `InsoGXSource.extract` checks it after the call. An email whose
country matches no country location is quarantined there and its answer is not
stored.

The drain parses the raw email again but makes no LLM call, so it cannot read
the country from the email. `InsoConnector.project` takes it from the Signal's
`countries`. Every clear-api query whose rows reach `project_signal` must
therefore ask for `countries { id name }`.

Source: `src/clear_pipeline/defs/gx_pipeline/sources.py` (`InsoGXSource.extract`);
`src/clear_pipeline/defs/signals/connectors.py` (`InsoConnector.project`)
