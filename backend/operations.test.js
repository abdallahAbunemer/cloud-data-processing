import test from 'node:test';
import assert from 'node:assert/strict';
import { validateDataset, validate_operation_options, select_group_columns } from './src/validation.js';
import { mapState } from './src/jobs.js';
import { checkId } from './src/storage.js';
import { authorize } from './src/auth.js';
const file = (name, content) => new File([content], name);
test('CSV validates rows and column names', async () => {
  assert.equal((await validateDataset(file('data.csv', 'region,amount\nA,5\nB,10\n'))).format, 'csv');
  for (const value of ['a,b\n1\n', 'a,a\n1,2\n', 'a,b\n', 'a,b\n"broken,3']) {
    await assert.rejects(validateDataset(file('invalid.csv', value)));
  }
});
test('JSON object and arrays, rejects malformed or scalar', async () => {
  for (const value of ['{"x":1}', '[{"x":1}]'])
    assert.equal((await validateDataset(file('data.json', value))).format, 'json');
  for (const value of ['[]', '[1]', '{broken', 'null'])
    await assert.rejects(validateDataset(file('invalid.json', value)));
});
test('Parquet signature checks', async () => {
  assert.equal(
    (await validateDataset(file('data.parquet', Buffer.from('PAR1abcdPAR1')))).format,
    'parquet'
  );
  await assert.rejects(validateDataset(file('data.parquet', 'not parquet')));
  await assert.rejects(validateDataset(file('data.pdf', 'not supported')));
});
test('operation validation and status mapping', () => {
  assert.deepEqual(validate_operation_options({ kind: 'clean', dropMissing: true, deduplicate: true }), {
    kind: 'clean',
    dropMissing: true,
    deduplicate: true,
  });
  assert.throws(() => validate_operation_options({ kind: 'clustering', features: ['x'], k: 1 }));
  assert.deepEqual(select_group_columns({ groupBy: 'category', sumColumn: 'amount' }), {
    groupBy: 'category',
    sumColumn: 'amount',
  });
  assert.deepEqual(['PENDING', 'RUNNING', 'COMPLETED', 'FAILED'].map(mapState), [
    'queued',
    'running',
    'completed',
    'failed',
  ]);
  assert.throws(() => checkId('../file'));
});

test('demo authentication rejects missing configuration and invalid credentials', () => {
  const env = {
    DEMO_USERNAME: 'admin',
    DEMO_PASSWORD: 'a-test-password-with-at-least-24-characters',
    DEMO_ORIGIN: 'http://127.0.0.1:3000',
  };
  const request = new Request(env.DEMO_ORIGIN);
  assert.equal(authorize(request, {}).status, 503);
  const denied = authorize(request, env);
  assert.equal(denied.status, 401);
  assert.match(denied.headers.get('WWW-Authenticate'), /^Basic /);
  assert.equal(
    authorize(new Request(env.DEMO_ORIGIN, { headers: { authorization: 'Basic invalid' } }), env).status,
    401
  );

  const authorization =
    'Basic ' + Buffer.from(env.DEMO_USERNAME + ':' + env.DEMO_PASSWORD).toString('base64');
  assert.equal(authorize(new Request(env.DEMO_ORIGIN, { headers: { authorization } }), env), null);
  assert.equal(
    authorize(new Request(env.DEMO_ORIGIN, { method: 'POST', headers: { authorization } }), env).status,
    403
  );
  assert.equal(
    authorize(
      new Request(env.DEMO_ORIGIN, {
        method: 'POST',
        headers: { authorization, origin: 'https://other.example' },
      }),
      env
    ).status,
    403
  );
  assert.equal(
    authorize(
      new Request(env.DEMO_ORIGIN, {
        method: 'POST',
        headers: { authorization, origin: env.DEMO_ORIGIN },
      }),
      env
    ),
    null
  );
});
