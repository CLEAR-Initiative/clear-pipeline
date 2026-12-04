import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { parseCodeowners, toRegex, ruleFor, isTeam } from './codeowners.mjs';

const rules = parseCodeowners(`
# comment line
/src/app/                 @Alice @Bob   # trailing comment
/src/app/secret.py        @Alice
/src/defs/*/prompts.py    @Carol
/src/providers/signal*.py @Carol
*.md                      @Dan
/.github/                 @CLEAR-Initiative/Admins @bob
`);

const owners = path => ruleFor(rules, path)?.owners;

test('parses patterns and lower-cases owners without the @', () => {
  assert.equal(rules.length, 6);
  assert.deepEqual(rules[0].owners, ['alice', 'bob']);
  assert.deepEqual(rules[5].owners, ['clear-initiative/admins', 'bob']);
});

test('a trailing / owns the whole directory', () => {
  assert.deepEqual(owners('src/app/a/b/c.py'), ['alice', 'bob']);
  assert.deepEqual(owners('.github/workflows/check.yml'), ['clear-initiative/admins', 'bob']);
  assert.equal(owners('src/application.py'), undefined);
});

test('the last match wins', () => {
  assert.deepEqual(owners('src/app/secret.py'), ['alice']);
  assert.deepEqual(owners('src/app/README.md'), ['dan']);
});

test('* stays within one path segment', () => {
  assert.deepEqual(owners('src/defs/analysis/prompts.py'), ['carol']);
  assert.equal(owners('src/defs/a/b/prompts.py'), undefined);
  assert.deepEqual(owners('src/providers/signal_locate.py'), ['carol']);
});

test('a pattern without / matches at any depth; a leading / anchors it', () => {
  assert.deepEqual(owners('docs/x/notes.md'), ['dan']);
  assert.ok(toRegex('/AGENTS.md').test('AGENTS.md'));
  assert.ok(!toRegex('/AGENTS.md').test('docs/AGENTS.md'));
});

test('isTeam tells a team from a user', () => {
  assert.ok(isTeam('clear-initiative/admins'));
  assert.ok(!isTeam('alice'));
});

// The merge gate and the review request must find the same owners, so the gate must
// use this module, not a copy of the matching code.
test('bot-greptile-automerge.yml matches owners with this module', () => {
  const yml = readFileSync(new URL('../workflows/bot-greptile-automerge.yml', import.meta.url), 'utf8');
  assert.match(yml, /\.github\/scripts\/codeowners\.mjs/);
  assert.doesNotMatch(yml, /function toRegex/);
  assert.doesNotMatch(yml, /\.split\(\/\\s\+\/\)/);
});
