---
status: staging
date: 2026-12-11
---

# The newsletter mailbox is read over IMAP only, and never changes

Newsletters that only reach us by email land in one shared mailbox, one
folder per source. `newsletter_mailbox` lists a folder's messages after a
cursor and returns their raw bytes. Parsing lives in each source's provider,
which never imports this module.

The pipeline never changes the mailbox. It opens a folder with EXAMINE
(read-only) and fetches bodies with `BODY.PEEK[]`, so no `\Seen` flag is set
and a person reading a newsletter in webmail can't make the pipeline skip it.

IMAP is the only transport, so the module is not an abstract interface. A
move to Microsoft Graph or an Outlook mailbox would replace the module, not
add a second implementation behind it.

Sender trust (`sender_rejection`) and the receipt time (`received_at`) live
here, not in a source provider: they read only the envelope headers, and
every newsletter on the mailbox needs them.

Source: `src/clear_pipeline/providers/newsletter_mailbox.py:51-88`, `:146-181`
