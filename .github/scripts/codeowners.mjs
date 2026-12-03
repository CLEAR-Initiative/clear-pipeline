// CODEOWNERS matching, shared by two workflows so they always agree on who owns a path:
//   bot-greptile-automerge.yml          — the merge gate: needs an owner's approval
//   request-code-owner-reviews.yml      — asks the owners for that review
// Both load this file from the default branch, never from the PR, so a PR cannot change
// how its own owners are found. Tests: node --test .github/scripts/codeowners.test.mjs

// Turns .github/CODEOWNERS text into rules, in file order. Owners are lower-cased and
// keep their form: `login` for a user, `org/team` for a team.
export function parseCodeowners(text) {
  return text.split('\n')
    .map(l => l.replace(/#.*/, '').trim())
    .filter(Boolean)
    .map(l => {
      const [pattern, ...owners] = l.split(/\s+/);
      return { re: toRegex(pattern), pattern, owners: owners.map(o => o.replace(/^@/, '').toLowerCase()) };
    });
}

// Supports the pattern forms the CODEOWNERS files use: a leading /, a trailing / for a
// directory, and * or ? within one path segment.
export function toRegex(pattern) {
  let p = pattern;
  const anchored = p.startsWith('/');
  if (anchored) p = p.slice(1);
  if (p.endsWith('/')) p = p.slice(0, -1);
  const body = p.split('').map(c => c === '*' ? '[^/]*' : c === '?' ? '[^/]' : c.replace(/[.+^${}()|[\]\\]/g, '\\$&')).join('');
  const prefix = anchored || p.includes('/') ? '^' : '^(?:.*/)?';
  return new RegExp(`${prefix}${body}(?:/.*)?$`);
}

// The rule that owns a path: the last match wins, as on GitHub. undefined when none does.
export function ruleFor(rules, path) {
  let rule;
  for (const r of rules) if (r.re.test(path)) rule = r;
  return rule;
}

export const isTeam = owner => owner.includes('/');
