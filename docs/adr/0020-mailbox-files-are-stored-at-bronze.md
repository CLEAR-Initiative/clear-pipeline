---
status: proposed
date: 2026-12-15
---

# A mailbox source stores an email's files at bronze, and nothing from a rejected sender

Ticket: [Exponential #2018](https://www.exponential.im/w/clear/products/clear/tickets/2018).

## Context

Partner emails carry files. Until this decision, a file existed only inside the
raw `.eml` object. One of 12 sample INSO emails carries the weekly incident list
as an `.xlsx`, and the body of that email is only a summary.

Measured on those 12 emails on 2026-12-15:

| What the email carries | Count | Largest size |
|---|---|---|
| Attachments | 1 (`.xlsx`) | 72,105 bytes |
| Inline images: logos, social icons, layout icons | 78 (8 different images) | 240 x 112 pixels |
| Inline images with information | 0 | not measured |

An email from a rejected sender was also copied to `quarantine/`. A sender is
rejected when it is not on the allowlist, or when DKIM and DMARC do not pass.

## Decision

The rules apply to every source built on `MailboxGXSource`.

1. **Attachments.** Store every part that the email marks as `attachment`,
   whatever its type. Also store a part that has a filename and is not an image,
   when it has no `Content-Disposition`, or when the email marks it as `inline`
   and it is not text. An email inside the email is stored whole, as one `.eml`
   file, whatever its disposition.
2. **Inline images.** Drop an inline image when its longest side is 300 pixels or
   less. Store every other inline image. Store an image when its size cannot be
   read.
3. **Place.** Bronze writes the files before any parsing, next to the email:

   ```
   raw/<source>/<day>/<email sha256>.eml
   raw/<source>/<day>/<email sha256>/files/<file sha256>.<ext>
   raw/<source>/<day>/<email sha256>/files/<file sha256>.meta.json
   ```

   The `.meta.json` object holds the filename, content type, size, file sha256
   and email sha256. For an inline image it also holds the `Content-ID` and the
   alt text. When two parts have the same bytes, one file is stored, with the
   filename of the first part.
4. **Wrong format.** When the pipeline cannot read a trusted email, the email goes
   to `quarantine/` and its files are copied to the same path there. A replay
   reads only the emails. The release from quarantine deletes the files too.
5. **Rejected sender.** Store no email and no file. Log the email's sha256 and the
   reason in readable text. When the sender is not on the allowlist, or when the
   email does not have exactly one `From` address, the reason holds the address or
   addresses. When a replay rejects an email, bronze deletes its copy and its files
   from `quarantine/`. The run still turns red:
   `quarantine_empty` fails, and its metadata counts `rejected` apart from
   `quarantined`.
6. **Failed write.** When a file cannot be stored or copied, log the email's
   sha256 and continue with the other files and the email. The stage where it
   failed counts it in its `files_failed` metadata. Bronze counts the files that it
   cannot store. Extract and silver count the objects that they cannot copy to
   `quarantine/`. The asset check `files_complete`, on `_push`, then fails with
   severity WARN and shows the count of each stage. It does not block: the run
   keeps the result it has without this check.

## Why

- The image rule drops all 78 decoration images of the samples and keeps the
  `.xlsx`. It does not use the filename or the alt text: the sender controls
  both, and 20 of the 78 images have no alt text.
- A mail program can mark a real file, such as a PDF, as `inline`. The
  first version of this rule dropped such a file with no log and no count. A named
  inline text part is more likely a part of the body.
- A rejected email is stored nowhere, so the log is the only place that shows which
  address to add when the allowlist is wrong.
- A wrong drop loses no data, because the `.eml` still holds every part.
- A rejected email has no proven sender, so its content has no use.
- The run stays red for a rejected sender because a wrong allowlist or a DKIM
  fault can reject every email. Green runs would hide that.

## Consequences

- A rejected email cannot be replayed from `quarantine/`. After a wrong allowlist
  is corrected, the email must be read from the mailbox again, and the source's
  cursor must be moved back for that.
- Copies of rejected emails made before this decision stay in `quarantine/` until
  the next replay of that source. That replay turns red once and deletes them.
- The `raw/` copy of an email that was trusted when bronze stored it is not
  deleted when a later replay rejects it.
- Nothing reads the stored files yet. What CLEAR does with them is a separate
  decision.

## Not certain

- No sample has an inline image with information. The 300-pixel limit comes from
  the decoration side only.
- No IOM DTM newsletter was available to measure. A banner over 300 pixels in that
  newsletter would be stored.
- Two kinds of inline part are still dropped with no log: a text part with a
  filename, and a part that has no filename and is not an image or an email. No
  sample has a named inline part that is not an image.
