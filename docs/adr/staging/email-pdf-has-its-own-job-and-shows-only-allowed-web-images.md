---
status: staging
date: 2026-12-23
---

# An email's PDF is rendered by its own job, in a child process, with only the web images of allowed hosts

Each mailbox source (INSO, the IOM DTM newsletter) has a `<source>_pdf` asset. It
renders each `.eml` in bronze as a PDF, so that a person can open the email as
evidence.

- **The path comes from the email alone.** `raw/<source>/<day>/<sha>.eml` becomes
  `<source>/pdfs/<day>/<sha>.pdf`. This is not ReliefWeb's layout, which holds the
  country and the document type. For INSO, both come from the LLM answer: a
  quarantined email has no answer, and the weekly list has no country. So a path
  with them leaves emails without a PDF. The PDF path can also be built from the
  `rawS3Key` of a Signal.
- **Its own job.** `<source>_pdf` is not a step of `<source>_gx`. All the steps of a run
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
- **Web images only from allowed hosts.** A source lists the hosts of its images
  (`pdf_image_hosts`). The newsletter allows `mcusercontent.com`, where IOM's
  own images are; INSO allows none. The job downloads only `https` images of these exact hosts, follows
  no redirect, stops at 5 MB and keeps only a PNG, JPEG or GIF image. Mailchimp's
  open-tracking host is not on the list, so the sender never learns that the email
  was opened. The URLs come from an email that passed the sender and DKIM check.
- **No social icons.** A source can list the parts, by `#id` or `.class`, that
  the PDF leaves out (`pdf_left_out`). The newsletter leaves out Mailchimp's
  social block (`.mcnFollowBlock`) and its own bar (`#canspamBarWrapper`), and
  their images are not downloaded. The rest of the footer stays, with IOM's
  copyright notice, so the stored copy says whose content it is.
- **Mailchimp image blocks are plain blocks.** WeasyPrint draws the text that
  follows over an image when a page break falls in the nested tables of a
  Mailchimp image block. The rule matches only Mailchimp's class names.
- **Images are stored beside the email.** Each image goes under the email's
  `files/` folder, with its URL in the sidecar, so the PDF keeps it when Mailchimp
  deletes it, and a later run does not download it again. The render reads the
  stored images and makes no web call.
- **Missing and unreachable images.** An image that is not found (HTTP 404 or 410),
  too large or not an image is left out of the PDF. When the host is down, the PDF
  waits for the next run. Both warn through the `images_complete` check.
- **Only the forwarded email.** When the HTML has Outlook's
  `mail-editor-reference-message-body`, a style rule hides everything else: the
  forward header, with the names and addresses of NRC staff, and the forwarder's
  own text. Other mail clients mark a forward differently, so their header stays.
  The way INSO emails reach the mailbox will change.

Source: `src/clear_pipeline/defs/gx_pipeline/email_pdf.py`;
`src/clear_pipeline/defs/gx_pipeline/mailbox_pdf.py` (`render_pdf`)
