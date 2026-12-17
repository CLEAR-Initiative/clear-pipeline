---
status: staging
date: 2026-12-17
---

# An IOM DTM newsletter email gives one Signal, or none

The newsletter carries several types of email. These rules are temporary. They
hold until the Data Coordinator answers which types become Signals and how to
treat an email with several displacements
([Exponential #1965](https://www.exponential.im/w/clear/products/clear/tickets/1965)).

| Email | Result |
|---|---|
| Early Warning Flash Alert with one displacement | One Signal |
| Early Warning Flash Alert with two or more displacements | Quarantine |
| Focused Flash Alert | No Signal, no quarantine: the `iom_dtm_flash_alerts` source already gives it |
| Any other type | Quarantine, until code handles the type |

A displacement is one group of people with its own number. One number for several
localities is one displacement.

**A large language model reads the email, and code checks its answer.** A parser
of the current template would refuse every email after a change of layout. An
answer that fails a check puts the email in quarantine:

- The subject must agree with the type: "Flash Alert", with or without "Focused".
- The description, origin, cause and destinations must be copied from the email.
- The email must state exactly the numbers of people and households of the answer.
  A second number means a displacement that the model missed.
- The description must state exactly the days of the answer. A sentence about a
  previous incident does not count.

The last two checks read English wording, such as "1,185 individuals" and "7 and
8 December". New wording sends the email to quarantine, and no wrong value
reaches a Signal.

**The Signal id is the Mailchimp campaign id, plus `:1`.** The campaign id comes
from the `X-Campaign` header, which all 12 emails of the test folder have. An email
that arrives twice keeps one id. The suffix leaves room for a second displacement
without a change of the existing ids. The content hash stays the bronze key.

**Each numbered update is a new Signal.** "Update 004" reports an additional number
of people on a new date, so a change to the first Signal would lose its number.

Source: `src/clear_pipeline/providers/iom_dtm_newsletter.py`;
`src/clear_pipeline/defs/gx_pipeline/sources.py` (`IomDtmNewsletterGXSource`)
