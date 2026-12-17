---
status: staging
date: 2026-12-17
---

# An email's PDF is rendered by its own job, in a child process, and loads nothing from the web

`inso_pdf` renders the `.eml` in bronze as a PDF, so that a person can open the
email as evidence.

- **The path comes from the email alone.** `raw/inso/<day>/<sha>.eml` becomes
  `inso/pdfs/<day>/<sha>.pdf`. This is not ReliefWeb's layout, which holds the
  country and the document type. For INSO, both come from the LLM answer: a
  quarantined email has no answer, and the weekly list has no country. So a path
  with them leaves emails without a PDF. The PDF path can also be built from the
  `rawS3Key` of a Signal.
- **Its own job.** `inso_pdf` is not a step of `inso_gx`. All the steps of a run
  share one process, and a Dagster priority ranks only the steps that are ready.
  So when a step waits for a retry, a PDF step in the same run starts before the
  push and can hold the Signals.
- **S3 is the work list.** Each run renders every email in bronze that has no PDF,
  so it also renders the emails ingested before this job and the emails that
  extraction quarantines.
- **One child process for each email.** Pango before 1.58.3 can write past a
  buffer when a text has many font features and spacing (CVE-2026-147323), and
  Debian trixie has no fix. A test email stops the process. Letter spacing, word
  spacing, justified text, pseudo-elements and page margins all reach this bug, so
  a style rule that blocks only letter spacing does not close it. The child has a
  time limit and gets no environment variables, so a crash or a hang costs one PDF
  and the child holds no credential.
- **Two kinds of failure.** An email that cannot be rendered is logged with its S3
  key, which holds its sha256, counted in `failed` and shown by the
  `pdf_complete` check. Each later run tries it again and warns again. An S3
  error fails the step, which Dagster retries twice.
- **As on a screen.** The render uses the `screen` styles and the HTML attributes
  such as `bgcolor`, because emails are written for a mail client, not for paper.
- **Nothing from the web.** Only `cid:` and `data:` images are shown. A web image
  can be a tracking pixel, which tells the sender that the email was opened. The
  INSO logo is a web image in some emails, so it can be missing from the PDF.

Source: `src/clear_pipeline/defs/gx_pipeline/inso_pdf.py`;
`src/clear_pipeline/defs/gx_pipeline/mailbox_pdf.py` (`render_pdf`)
