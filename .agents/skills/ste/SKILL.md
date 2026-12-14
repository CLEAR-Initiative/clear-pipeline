---
name: ste
description: The writing standard for text that other people read, based on ASD-STE100 Simplified Technical English. Use when you write or rewrite a ticket, PR body, PRD, ADR, decision, page or report, when the user says "use STE" or "make this readable", or when another skill needs its output written.
---

# STE

Write for a **cold reader**: a person who was not in this session and must act on the text. They know the product. They do not know what you tried, what you found first, or the names you made up on the way.

The rules are based on ASD-STE100, Simplified Technical English. They are not the full standard.

## 1. Find the terms

Read `docs/agents/domain.md` at the repo root. If it has a `**Terms file**` line, read that file. The value is a path in the repo, or `<owner>/<repo>:<path>` for a file in another GitHub repo. Read the second form with:

```bash
gh api "repos/<owner>/<repo>/contents/<path>" -H "Accept: application/vnd.github.raw"
```

Then read the repo's `CONTEXT.md`, if it has one. Where the two disagree, the terms file wins. With neither, use the names that the code and the UI use.

## 2. State the point

Before you write, state the main point in one or two sentences: what is true now, and what the reader must do or decide. Put it first in the text. If you cannot state it, the thinking is not finished. Go back to the work.

## 3. Write

**Argument**

1. Put the conclusion first. Then give the evidence, then what is not certain, then what the reader must do.
2. Give the result, not the history of the work. Keep a step of the history only when the reader needs it to trust the result.
3. Give the reason for each request and each decision.
4. Mark what you did not check. Keep a fact and a guess in separate sentences.

**Words**

5. Use one word for one meaning. When you have chosen a term, repeat it.
6. Use the terms from step 1. If you need a term that is not there, explain it where you first use it and propose it in your report.
7. Start with a Terms table (`Term | Meaning here`) when the text uses terms that a cold reader does not know. Leave the table out when there are none.
8. Use common words. Write the full name before its abbreviation.
9. Use the real name or number of a thing (ticket #1506), with a link. Labels from your own plan, such as "Option B" or "N1", mean nothing to a cold reader.

**Sentences**

10. Keep an instruction to 20 words and a description to 25 words.
11. Write one idea in each sentence, and one instruction in each step.
12. Use the active voice, and name who or what does the action.
13. Start an instruction with the verb. Put a condition before the instruction: "If the check fails, run it again."
14. Write full sentences, with their articles and verbs.

**Layout**

15. Use a numbered list for steps, a table to compare items on the same points, and prose for reasons.

Rules 5 to 15 do not apply to text you copy: quotes, logs, code, commands, and EARS requirement statements ("the system shall …"). Copy it exactly.

**The calling skill decides the structure.** Keep its template, headings and order. A Terms table goes above the first heading, or inside the first section when a check reads the headings.

## 4. Check

1. Run the script on the draft. `<skill-dir>` is the folder of this `SKILL.md`.

   ```bash
   python3 -I <skill-dir>/check_terms.py <draft.md> --repo <repo-root>
   ```

   It lists words in the terms file's **Avoid** column, and sentences over 25 words. It cannot know what you mean, so decide on each result. "Ticket" can be wrong for a customer request and right for a train ticket. Split each long sentence, or keep it if a split makes it less clear.

2. Read the draft as the cold reader. For a PRD, a page, a report or a set of tickets, give it to a sub-agent instead, because you cannot forget what you know. Send one sub-agent the text only, with no background, and ask:

   > You have only this text. (1) What is the main point? (2) What must the reader do first, and what does done look like? (3) What stops you from starting: words, steps or facts that are missing, unclear or contradictory?

   If an answer is wrong, fix the text. For each item in the third list, find the answer in the code, the PR or the ticket, and write it in. If nobody recorded the answer, put the question under **Open questions**: a gap that the reader can see is safe, and an invented answer is not. One round is enough.

The text is done when you have decided on each result of the script, the cold reader's answers are correct, and each gap is closed or listed.
