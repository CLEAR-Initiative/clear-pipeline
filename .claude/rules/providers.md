---
paths:
  - "src/clear_pipeline/providers/**"
---
`providers/` holds **connectors**: clients for an external system (source APIs, LLM, S3, clear-api). Code one area uses lives in that area's folder under `defs/`, next to its asset. When two or more areas need code that connects to nothing, ask the user which folder it goes in.

Before adding a file here, name the external system it connects to. This applies to new files; existing ones stay where they are until their refactor.
