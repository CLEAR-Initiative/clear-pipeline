---
status: staging
date: 2026-12-23
---

# An email's PDF is rendered by its own job, in a child process, with only the web images of allowed hosts

Each mailbox source (INSO, the IOM DTM newsletter) has a `<source>_pdf` asset. It
renders each `.eml` in bronze as a PDF, so that a person can open the email as
evidence.

- **ReliefWeb's layout, with a fixed country and type.** `raw/<source>/<day>/<sha>.eml`
  becomes `<source>/pdfs/sdn/email/<sha>/<sha>.pdf`, built with
  `kb_sources.paths.pdf_key`, like ReliefWeb's `reliefweb/pdfs/<iso3>/situation-report/`.
  Each mailbox source gives its country (`pdf_iso3`): INSO's sender and the
  newsletter cover Sudan only. The type is `email` for both. So the path needs no
  LLM answer, and the weekly list, which has no answer and no country column, gets
  a PDF too. When a source covers a second country, its country must come from the
  email, and this choice changes.
- **No PDF in quarantine.** An email with a copy under `quarantine/<source>/` gets no
  PDF. When a replay succeeds, the copy is deleted, and the next run renders the email.
- **Its own job.** `<source>_pdf` is not a step of `<source>_gx`. All the steps of a run
  share one process, and a Dagster priority ranks only the steps that are ready.
  So when a step waits for a retry, a PDF step in the same run starts before the
  push and can hold the Signals.
- **S3 is the work list.** Each run renders every email in bronze that has no PDF,
  so it also renders the emails ingested before this job and the emails that leave
  quarantine.
- **One child process for each email.** Pango before 1.58.3 can write past a
  buffer when a text has many font features and spacing (CVE-2026-147323), and
  Debian trixie has no fix. A test email stops the process. Letter spacing, word
  spacing, justified text, pseudo-elements and page margins all reach this bug, so
  a style rule that blocks only letter spacing does not close it. The child has a
  time limit and gets no environment variables, so a crash or a hang costs one PDF.
  The child runs as the same user, so it can still read the parent's `/proc`
  environment. The parent checks again that each image URL the child returns is
  `https` on an allowed host before it downloads it.
- **Two kinds of failure.** An email that cannot be rendered is logged with its S3
  key, which holds its sha256, counted in `failed` and shown by the
  `pdf_complete` check. Each later run tries it again and warns again. An S3
  error fails the step, which Dagster retries twice.
- **As on a screen.** The render uses the `screen` styles and the HTML attributes
  such as `bgcolor`, because emails are written for a mail client, not for paper.
- **One style for each source.** A source gives its PDF a style rule and the
  hosts of its images (`pdf_style`, `pdf_image_hosts`). The style is renderer
  code, so it is in `defs/gx_pipeline/pdf_styles.py`. The hosts name the external
  system the images come from, so they are in the source's provider module.
  The renderer itself keeps only the page size.
  - INSO: when the HTML has Outlook's `mail-editor-reference-message-body`,
    only that part is shown, so the forward header with the names and addresses of
    NRC staff is not. Other mail clients mark a forward differently, so their
    header stays. The way INSO emails reach the mailbox will change.
  - The newsletter: Mailchimp's image blocks are laid out as plain blocks, because
    WeasyPrint draws the next text over an image when a page break falls in their
    nested tables. The social block and Mailchimp's bar are hidden. The rest of
    the footer stays, with IOM's copyright line. IOM has a partnership with NRC.
- **The render says which images it needs.** WeasyPrint asks only for the images
  it shows, so the first render lists the `https` images of the allowed hosts
  that it could not get. The job downloads those and renders again. So a hidden
  part never costs a download, and no second HTML parser has to guess what is
  shown. INSO allows no host, so it renders once. Mailchimp's open-tracking host
  is not allowed, so the sender never learns that the email was opened.
- **Download limits.** Only `https`, exact host, no redirect, at most 5 MB, and
  only a file that Pillow reads as a PNG or JPEG: the rules of #1965 that Cyril
  approved for this source. Pillow's `verify()` checks the file, and an image of
  more than 25 million pixels is refused before it is decoded, as Cyril asked in
  the review: Pillow's own limit is about 179 million. Pillow's decompression bomb
  warning is an error. The job stores a fresh copy that Pillow decodes and encodes
  again, not the bytes it received. The URLs come from an email that passed the
  sender and DKIM check.
- **Images are stored beside the email.** Each image goes under the email's
  `files/` folder, with its URL in the sidecar. So the PDF keeps it when Mailchimp
  deletes it, and a later run does not download it again.
- **Missing and unreachable images.** An image that is not found (HTTP 404 or
  410), too large or not an image is left out of the PDF. When the host is down,
  the PDF waits for the next run. Both warn through the `images_complete` check.

Source: `src/clear_pipeline/defs/gx_pipeline/email_pdf.py`;
`src/clear_pipeline/defs/gx_pipeline/mailbox_pdf.py` (`render_pdf`)
