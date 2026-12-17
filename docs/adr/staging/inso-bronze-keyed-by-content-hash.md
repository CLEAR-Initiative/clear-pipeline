---
status: staging
date: 2026-12-04
---

# An INSO email is keyed in bronze by its content hash

`InsoGXSource.external_id` is the SHA-256 of the raw email, not the
newsletter's serial number. The serial comes from the LLM answer, and an email
whose answer is refused must still land in bronze, where it can be quarantined and
replayed.

Source: `src/clear_pipeline/defs/gx_pipeline/sources.py` (`MailboxGXSource.external_id`)
