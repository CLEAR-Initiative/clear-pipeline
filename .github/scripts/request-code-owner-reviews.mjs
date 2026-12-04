// Decides whom request-code-owner-reviews.yml asks to review a PR. Pure: the workflow
// reads GitHub and passes the facts in. Tests: node --test .github/scripts/request-code-owner-reviews.test.mjs
import { ruleFor, isTeam } from './codeowners.mjs';

export const MARKER = '<!-- code-owner-review-request -->';

// rules      parseCodeowners() of CODEOWNERS on the base branch
// paths      the changed paths to request owners for
// author     the PR author's login, lower-cased
// requested  owners already requested: user logins and `org/team`, lower-cased
// approvers  logins whose latest review approves the head commit, lower-cased
//
// A path whose rule already has an approval on the head commit needs nothing: that is
// what the merge gate in bot-greptile-automerge.yml checks. The author is never
// requested (GitHub rejects it); a path the author alone owns goes to `authorOnly`.
export function planReviewRequests({ rules, paths, author, requested, approvers }) {
  const users = new Set();
  const teams = new Set();
  const authorOnly = [];
  for (const path of paths) {
    const rule = ruleFor(rules, path);
    if (!rule || !rule.owners.length) continue;
    if (rule.owners.some(o => approvers.has(o))) continue;
    const others = rule.owners.filter(o => o !== author);
    if (!others.length) {
      authorOnly.push(path);
      continue;
    }
    for (const o of others) if (!requested.has(o)) (isTeam(o) ? teams : users).add(o);
  }
  return { users: [...users], teams: [...teams], authorOnly };
}

// The PR comment. `authorOnly` and `failed` are lists of strings; returns null when
// there is nothing to say.
export function commentBody({ author, authorOnly, failed }) {
  const parts = [];
  if (authorOnly.length) {
    const list = authorOnly.slice(0, 10).map(p => `\`${p}\``).join(', ') +
      (authorOnly.length > 10 ? ` and ${authorOnly.length - 10} more` : '');
    parts.push(`@${author} is the only code owner of ${list}, so no review was requested for ` +
      `${authorOnly.length > 1 ? 'these paths' : 'this path'}. GitHub does not let the author approve ` +
      'their own PR, so the auto-merge bot will not merge it. Merge it by hand after a review, ' +
      'or add a second owner for these paths in `.github/CODEOWNERS`.');
  }
  if (failed.length) {
    parts.push(`Could not request a review from ${failed.join('; ')}. Ask them by hand.`);
  }
  return parts.length ? `${MARKER}\n${parts.join('\n\n')}` : null;
}
