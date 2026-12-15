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
   whatever its type. An attached email is stored whole, as one `.eml` file.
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
   alt text.
4. **Wrong format.** When the pipeline cannot read a trusted email, the email goes
   to `quarantine/` and its files are copied to the same path there. A replay
   reads only the emails. The release from quarantine deletes the files too.
5. **Rejected sender.** Store no email and no file. Log the email's sha256 and the
   reason. The run still turns red: `quarantine_empty` fails, and its metadata
   counts `rejected` apart from `quarantined`.
6. **Failed write.** When a file cannot be stored or copied, log the email's
   sha256 and continue with the email. Bronze counts it in `files_failed`.

## Why

- The image rule drops all 78 decoration images of the samples and keeps the
  `.xlsx`. It does not use the filename or the alt text: the sender controls
  both, and 20 of the 78 images have no alt text.
- A wrong drop loses no data, because the `.eml` still holds every part.
- A rejected email has no proven sender, so its content has no use.
- The run stays red for a rejected sender because a wrong allowlist or a DKIM
  fault can reject every email. Green runs would hide that.

## Consequences

- A rejected email cannot be replayed from `quarantine/`. After a wrong allowlist
  is corrected, the email must be read from the mailbox again, and the source's
  cursor must be moved back for that.
- Copies of rejected emails made before this decision stay in `quarantine/`.
- Nothing reads the stored files yet. What CLEAR does with them is a separate
  decision.

## Not certain

- No sample has an inline image with information. The 300-pixel limit comes from
  the decoration side only.
- No IOM DTM newsletter was available to measure. A banner over 300 pixels in that
  newsletter would be stored.
- A file that is not an image and that the sender marks as `inline` is not
  stored. Some mail programs can send a PDF this way. No sample does.
