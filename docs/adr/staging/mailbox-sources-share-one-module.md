---
status: staging
date: 2026-12-18
---

# Mailbox sources share one module, and keep only their prompt, their answer model and their check

Ticket: [Exponential #2179](https://www.exponential.im/w/clear/products/clear/tickets/2179).

## Context

INSO and the IOM DTM newsletter are mailbox sources. `MailboxGXSource` already
shares the mailbox steps: fetch, cursor, sender check, files and replay
([ADR 0020](../0020-mailbox-files-are-stored-at-bronze.md)).

After the fetch, the newsletter read its email with INSO's code: `inso.parse`,
`inso.squash` and `inso.match_country`. So the newsletter depended on the INSO
module, and a third mailbox source would have depended on it too.

Each source also had its own copy of the same three steps:

1. Put the subject and the text of the email in one user prompt.
2. Send the prompt to the `extraction` LLM role, and get an answer in the
   source's answer model.
3. Check the answer against the email. If the answer is not usable, move the
   email to `quarantine/` with the reason `extraction: <error>`.

The copies were `inso.read_email` and `iom_dtm_newsletter.read_newsletter`, and
the `extract` methods of `InsoGXSource` and `IomDtmNewsletterGXSource`. Only the
prompt, the answer model, the token limit, the cache key and the check were
different.

## Decision

1. The module `providers/mailbox_source.py` holds the email code that both
   mailbox sources use:
   - `parse` and `sent_at` read an email into an `Email` (message id, subject,
     sent time and text). They raise `EmailError`.
   - `squash` puts the text on one line, for the checks.
   - `read_answer` does steps 1 and 2, then runs the source's check.

   `InsoReport` is an `Email` with the INSO Excel files added.
2. `inso.py` and `iom_dtm_newsletter.py` import `mailbox_source`. Neither imports
   the other. Each one turns `EmailError` into its own error (`InsoParseError`,
   `NewsletterError`), with the same message.
3. `mailbox_source` does not read the mail server. `newsletter_mailbox` reads
   the mail server and does not call the LLM. INSO adds its Excel files to the
   email in `inso.parse`, because no other source uses them.
4. `match_country` moves to `providers/location.py`, because it finds a
   location, not an email. It keeps its own rules. `location.py` has a second
   country-name match (`resolve_country_only_location`) with different rules. A
   merge of the two can change the country of some Signals, so it is not part
   of this change.
5. `MailboxGXSource._country` finds the country of a Signal for both sources,
   with one cache of the country locations. The newsletter gives its fixed
   country (`iom_dtm_newsletter.COUNTRY`).
6. Each mailbox source gives these items to `read_answer`:

   | Item | INSO | IOM DTM newsletter |
   |---|---|---|
   | The email: an object with `subject` and `text` | `InsoReport` | `Newsletter` |
   | The system prompt | `EMAIL_SYSTEM_PROMPT` | `NEWSLETTER_SYSTEM_PROMPT` |
   | The answer model | `EmailAnswer` | `NewsletterAnswer` |
   | The token limit | 8192 | 4096 |
   | The cache key (the prompt version) | `EMAIL_PROMPT_VERSION` | `NEWSLETTER_PROMPT_VERSION` |
   | A check that raises the source's error when the answer is wrong | `inso._check_answer` | `iom_dtm_newsletter._check_answer` |

7. In `sources.py`, `_unusable_answer_quarantined(<source error>)` does step 3
   in `extract`. It turns the source's error, and an LLM answer that cannot be
   read, into `Quarantined("extraction: <error>")`.
8. The work that only one source does stays in that source:
   - INSO reads the weekly Excel list with one more LLM call for each row
     (`inso_weekly`). That call does not use `read_answer`, because its input
     is a row of the list, not an email.
   - The newsletter refuses an email from its subject before the LLM call.
   - `InsoGXSource.to_silver_batch` keeps its own `InsoParseError` to
     `Quarantined` step. The shared step would also catch the LLM errors, and
     no LLM call happens there.

The prompts, the answer models and the checks do not change. The Signals do not
change.

## How another source uses it

A new mailbox source reads its email with `mailbox_source.parse`. It gives the
six items in the table, and calls `read_answer` inside
`_unusable_answer_quarantined`.

The IOM DTM flash alerts export is the nearest other source. It is not an email:
it comes from an export. To use `read_answer`, it must give these items:

- An object with `subject` and `text`. `FlashAlert` has `title`, not `subject`,
  so it needs a small adapter that gives the title as `subject`.
- Its system prompt, its answer model, its token limit and its cache key.
- A check that raises `ExtractedFlowError`.

This change does not move the flash alerts export, for two reasons:

- Its user prompt today is not `<email>` text (`extracted_flow_store.ask`). A
  change to that prompt can change its answers.
- Its quarantine keeps the answer next to the error. A mailbox source keeps the
  email.

## Consequences

- A fix to the email prompt frame or to the LLM call applies to all mailbox
  sources.
- Tests replace the LLM at `mailbox_source.make_llm_provider`, for both sources.
- `inso.read_email` and `iom_dtm_newsletter.read_newsletter` stay. They are the
  entry points that the source tests call. `read_email` only calls
  `read_answer`. `read_newsletter` first refuses an email by its subject.
