---
status: staging
date: 2026-12-16
---

# INSO's casualties add up the people killed and injured

Selim's taxonomy defines casualties as people dead, injured or missing, and he
wants each figure stored on its own. A Signal has one `casualties` column, so
until separate columns exist INSO sends the sum of the people killed and
injured. The description states each number, and `rawData.incident` keeps
`killed` and `injured` apart, so the columns can be filled later.

A count the email does not give is left out of the sum. When it gives neither,
`casualties` stays null. Two cases are not in the sum: people missing, which
the prompt does not extract, and one number for killed and injured together,
which the prompt returns as null for both.

This is an exception to ADR-0019, where casualties count deaths only. ACLED,
Dataminr and the event rewrite still count deaths, so an event that groups
INSO with another source adds up two different figures.

Source: `src/clear_pipeline/providers/inso.py` (`build_inso_signal_inputs`)
