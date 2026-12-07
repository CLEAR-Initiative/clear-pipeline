---
status: staging
date: 2026-12-04
---

# INSO extraction resolves the country before calling the model

`InsoGXSource.extract` calls `_country` before the LLM split, and discards its
result. An email whose country matches no country location is quarantined
there, so it never costs a model call. Do not remove the call as unused.

Source: `src/clear_pipeline/defs/gx_pipeline/sources.py:590`
