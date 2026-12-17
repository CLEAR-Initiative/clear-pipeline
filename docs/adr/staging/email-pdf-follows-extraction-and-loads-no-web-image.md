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
- **Beside the Signals, and last.** No asset depends on `<source>_pdf`. All the
  steps of a run share one process, so a render that hangs would hold the steps
  after it. A negative `dagster/priority` makes `<source>_pdf` start only when no
  other step is ready, which is after the push.
- **Two kinds of failure.** An email that cannot be rendered, or that is not from
  a pipeline country, is logged with its sha256, counted in `failed` and shown by
  the `pdf_complete` check. The next run does not try it again. An S3 or clear-api
  error fails the step, which Dagster retries twice. The run is then red, and a
  person can re-execute it from the failed step.
- **As on a screen.** The render uses the `screen` styles and the HTML attributes
  such as `bgcolor`, because emails are written for a mail client, not for paper.
- **Nothing from the web.** Only `cid:` and `data:` images are shown. A web image
  can be a tracking pixel, which tells the sender that the email was opened. The
  INSO logo is a web image in some emails, so it can be missing from the PDF.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py` (`_pdf`);
`src/clear_pipeline/defs/gx_pipeline/mailbox_files.py` (`message_pdf`)
