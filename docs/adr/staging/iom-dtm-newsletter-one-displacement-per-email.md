---
status: staging
date: 2026-12-26
---

# An IOM DTM newsletter email gives one Signal, or goes to quarantine

The newsletter carries several types of email. Only the Early Warning Flash Alerts
become Signals ([D-0370](https://www.exponential.im/w/clear/decisions/d/cmxrpk3sc003fjq07e08efgu3),
proposed). D-0370 sends the Focused Flash Alerts and the Cross-Border Monitoring
Reports to analysis. Until we know if CLEAR already has them from ReliefWeb
([Exponential #2201](https://www.exponential.im/w/clear/products/clear/tickets/2201)),
both stay in quarantine, so no email is lost.

| Email | Result |
|---|---|
| Early Warning Flash Alert with one displacement | One Signal |
| Early Warning Flash Alert with two or more displacements | Quarantine |
| Focused Flash Alert, Cross-Border Monitoring Report | Quarantine, until #2201 is done |
| Any other type | Quarantine, until code handles the type |

A displacement is one group of people with its own number. One number for several
localities is one displacement.

**A large language model reads the email, and code checks its answer.** A parser
of the current template would refuse every email after a change of layout. An
answer that fails a check puts the email in quarantine:

- The subject must agree with the type: "Flash Alert", with or without "Focused".
  A subject without "Flash Alert", or with "Focused", goes to quarantine before
  the model call.
- The description must be copied from the email: each of its sentences must be
  in the email, in the same order. The model returns no places and no causes.
  Nothing read them, and to copy a place "with its locality and state" the
  model joined text from two sentences, so a correct email went to quarantine.
- The email must state the number of people and the number of households of the
  answer. A number is a figure or a word ("two hundred", "thousands") in the
  four words before a noun such as "individuals", "residents" or "families". A
  single stated number must equal the answer. When the email writes the figure
  as one dash range ("4,975-5,750 individuals"), the answer must be a number
  inside that range, and the model returns the higher end, so the Signal keeps
  one value that does not change between runs. A second separate number, a range
  written in words ("between 1,000 and 1,185"), or the same number for a second
  group still means a displacement that the model missed, and the email goes to
  quarantine.
- The start date and the end date of the answer must be on or before the date
  the email was sent, and not more than 180 days before it. The end date must
  not be before the start date, and an end date needs a start date. The check
  does not read the dates in the email: the email also states the date it was
  sent, and that date is not a displacement date. A date that the model gives
  in that window passes, also when it is the date the email was sent. When the
  answer has no date, the Signal has no start date, and grouping uses the date
  the email was sent.

The number check reads English wording, such as "1,185 individuals". New
wording sends the email to quarantine, and no wrong value reaches a Signal.

**The drain places the Signal from the email subject only.** The subject gives
the locality and the state that people left. The description also names the
places that people went to, and the drain could choose one of them.

**The Signal id is the Mailchimp campaign id, plus `:1`.** The campaign id comes
from the `X-Campaign` header, which all 12 emails of the test folder have. An email
that arrives twice keeps one id. The suffix leaves room for a second displacement
without a change of the existing ids. The content hash stays the bronze key.

**Each numbered update is a new Signal.** "Update 004" reports an additional number
of people on a new date, so a change to the first Signal would lose its number.

Source: `src/clear_pipeline/providers/iom_dtm_newsletter.py`;
`src/clear_pipeline/defs/gx_pipeline/sources.py` (`IomDtmNewsletterGXSource`)
