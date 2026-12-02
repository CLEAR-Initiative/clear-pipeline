# Comments moved out of the code (staging)

`scripts/check_comments.py` bans comments and docstrings in Python (see
[CODING_STANDARDS.md](../../../CODING_STANDARDS.md)). When a folder is cleaned,
each comment that still carried information lands here, in one file per source
file:

- **Decisions**: a non-obvious decision. A person turns it into a numbered ADR
  in `docs/adr/`, merges it into an existing one, or drops it.
- **Hacks to fix**: a comment that excused a shortcut. A person files a ticket
  for it, or drops it.

Comments that only repeated the code, or described code that has changed, were
deleted and are not listed. Line numbers refer to the file at the commit named
at the top of each page.
