---
paths:
  - "src/clear_pipeline/providers/**"
---
`providers/` holds **connectors**: clients for an external system (source APIs, LLM, S3, clear-api). Code one area uses lives in that area's folder under `defs/`, next to its asset.

A file here names the external system it connects to; if it connects to nothing, ask the user. Existing files stay where they are until their refactor.
