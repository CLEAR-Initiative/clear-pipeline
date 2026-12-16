---
status: staging
date: 2026-12-16
---

# An email's PDF is rendered after extraction, beside the Signals, and loads nothing from the web

A mailbox source with a `pdf_folder` hook gets a `<source>_pdf` asset. It renders
the `.eml` in bronze as a PDF, so that a person can open the email as evidence.

- **After extraction.** The PDF path holds the country and the email type. For
  INSO, both come from the LLM answer, so `<source>_pdf` reads `<source>_extract`.
  An email that extraction quarantines gets no PDF until it is replayed.
- **Beside the Signals.** No asset depends on `<source>_pdf`. A failed render is
  logged with the email's sha256 and counted in the `failed` metadata. The next
  run does not try it again.
- **Nothing from the web.** Only `cid:` and `data:` images are shown. A web image
  can be a tracking pixel, which tells the sender that the email was opened. The
  INSO logo is a web image in some emails, so it can be missing from the PDF.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py` (`_pdf`);
`src/clear_pipeline/defs/gx_pipeline/mailbox_files.py` (`message_pdf`)
