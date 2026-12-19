// Copyright (c) 2026 Databricks, Inc.
// SPDX-License-Identifier: Apache-2.0

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const workflow = fs.readFileSync(
  path.join(__dirname, '..', 'trigger-integration-tests.yml'),
  'utf8',
);
const group = workflow.match(/^concurrency:\n  group: (.+)$/m)[1];

// The concurrency key uses the JS-compatible subset of GitHub expressions.
// Evaluate the actual key so removing its label isolation reproduces the race.
function concurrencyGroup({ action, label, number = 574, headSha, ref } = {}) {
  const github = {
    workflow: 'Trigger Integration Tests',
    event: {
      action,
      label: { name: label },
      pull_request: { number: headSha || ref ? undefined : number },
      merge_group: { head_sha: headSha },
    },
    ref,
  };
  return group.replace(/\$\{\{(.*?)\}\}/g, (_, expression) =>
    String(vm.runInNewContext(expression, { github })),
  );
}

test('unrelated labels cannot cancel PR auto-pass or integration dispatch', () => {
  for (const label of ['ai-assisted', 'bug']) {
    for (const action of ['opened', 'synchronize', 'reopened']) {
      assert.notEqual(
        concurrencyGroup({ action: 'labeled', label }),
        concurrencyGroup({ action }),
      );
    }
    assert.notEqual(
      concurrencyGroup({ action: 'labeled', label }),
      concurrencyGroup({ action: 'labeled', label: 'integration-test' }),
    );
  }
});

test('pushes still supersede stale PR runs and integration-test previews', () => {
  const onPush = concurrencyGroup({ action: 'synchronize' });
  for (const action of ['opened', 'reopened']) {
    assert.equal(concurrencyGroup({ action }), onPush);
  }
  assert.equal(
    concurrencyGroup({ action: 'labeled', label: 'integration-test' }),
    onPush,
  );
});

test('different PRs do not cancel each other', () => {
  assert.notEqual(concurrencyGroup({ number: 574 }), concurrencyGroup({ number: 575 }));
});

test('merge groups remain isolated by head SHA', () => {
  assert.equal(concurrencyGroup({ headSha: 'abc' }), 'Trigger Integration Tests-abc');
  assert.notEqual(concurrencyGroup({ headSha: 'abc' }), concurrencyGroup({ headSha: 'def' }));
});

test('events without a PR or merge group still fall back to the ref', () => {
  assert.equal(
    concurrencyGroup({ ref: 'refs/heads/main' }),
    'Trigger Integration Tests-refs/heads/main',
  );
});
