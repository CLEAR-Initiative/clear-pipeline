import { test } from 'node:test';
import assert from 'node:assert/strict';
import { parseCodeowners } from './codeowners.mjs';
import { planReviewRequests, commentBody, MARKER } from './request-code-owner-reviews.mjs';

const rules = parseCodeowners(`
/src/llm.py   @pranman @Prajjawalk
/.github/     @positonic @Prajjawalk
/AGENTS.md    @positonic
/infra/       @CLEAR-Initiative/ops
`);

const plan = over => planReviewRequests({
  rules, paths: [], author: 'someone', requested: new Set(), approvers: new Set(), ...over,
});

test('requests each owner of each matched path, once', () => {
  const p = plan({ paths: ['src/llm.py', '.github/workflows/a.yml', '.github/CODEOWNERS', 'README.md'] });
  assert.deepEqual(p.users.sort(), ['positonic', 'prajjawalk', 'pranman']);
  assert.deepEqual(p.teams, []);
  assert.deepEqual(p.authorOnly, []);
});

test('never requests the author', () => {
  const p = plan({ paths: ['.github/x.yml'], author: 'positonic' });
  assert.deepEqual(p.users, ['prajjawalk']);
  assert.deepEqual(p.authorOnly, []);
});

test('a path the author alone owns is reported, not requested', () => {
  const p = plan({ paths: ['AGENTS.md', '.github/x.yml'], author: 'positonic' });
  assert.deepEqual(p.users, ['prajjawalk']);
  assert.deepEqual(p.authorOnly, ['AGENTS.md']);
});

test('skips owners already requested', () => {
  const p = plan({ paths: ['src/llm.py'], requested: new Set(['pranman']) });
  assert.deepEqual(p.users, ['prajjawalk']);
});

test('skips a path an owner already approved on the head commit', () => {
  const p = plan({ paths: ['src/llm.py', 'AGENTS.md'], approvers: new Set(['pranman']) });
  assert.deepEqual(p.users, ['positonic']);
});

test('a team owner is requested as a team', () => {
  const p = plan({ paths: ['infra/main.tf'] });
  assert.deepEqual(p.users, []);
  assert.deepEqual(p.teams, ['clear-initiative/ops']);
  assert.deepEqual(plan({ paths: ['infra/main.tf'], requested: new Set(['clear-initiative/ops']) }).teams, []);
});

test('no owned path, nothing to do', () => {
  assert.deepEqual(plan({ paths: ['README.md'] }), { users: [], teams: [], authorOnly: [] });
});

test('comment names the author-only paths and the failed requests', () => {
  assert.equal(commentBody({ author: 'positonic', authorOnly: [], failed: [] }), null);
  const body = commentBody({ author: 'positonic', authorOnly: ['AGENTS.md'], failed: ['team @clear-initiative/ops (HTTP 422)'] });
  assert.ok(body.startsWith(MARKER));
  assert.match(body, /@positonic is the only code owner of `AGENTS\.md`/);
  assert.match(body, /Could not request a review from team @clear-initiative\/ops \(HTTP 422\)/);
});
