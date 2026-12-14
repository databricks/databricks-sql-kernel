// Copyright (c) 2026 Databricks, Inc.
// Licensed under the Apache License, Version 2.0.

// Run after `cargo build --locked`: node --test tests/auth-external.test.cjs.
// NAPI_TEST_BINARY can point to a shared target directory's debug library.
const assert = require('node:assert/strict');
const { execFile } = require('node:child_process');
const http = require('node:http');
const path = require('node:path');
const { test } = require('node:test');
const { promisify } = require('node:util');

const binary = path.resolve(process.env.NAPI_TEST_BINARY || path.join(__dirname, '../target/debug/libdatabricks_sql_kernel_napi.so'));
const native = { exports: {} };
process.dlopen(native, binary);
const { openSession } = native.exports;

async function withServer(run) {
  const requests = [];
  const server = http.createServer((req, res) => {
    requests.push({ method: req.method, url: req.url, headers: req.headers });
    req.resume();
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify(req.method === 'POST'
      ? { session_id: '00000000-0000-0000-0000-000000000001' }
      : {}));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const options = {
    hostName: `http://127.0.0.1:${server.address().port}`,
    httpPath: '/sql/1.0/warehouses/0000000000000001',
    authMode: 'External',
    telemetryEnabled: false,
    retryMaxAttempts: 1,
    socketTimeoutMs: 2000,
    customHeaders: [{ name: 'X-Probe', value: 'configured' }],
  };
  try {
    await run(options, requests);
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
}

test('resolved provider supplies fresh headers and overrides configured headers', async () => {
  await withServer(async (options, requests) => {
    let calls = 0;
    const connection = await openSession(options, async () => [
      { name: 'Authorization', value: `Bearer token-${++calls}` },
      { name: 'X-Probe', value: 'provider' },
    ]);
    await connection.close();
    assert.equal(requests.length, 2);
    assert.equal(calls, 2);
    assert.deepEqual(requests.map((r) => r.headers.authorization), ['Bearer token-1', 'Bearer token-2']);
    assert.ok(requests.every((r) => r.headers['x-probe'] === 'provider'));
  });
});

test('rejected provider fails unauthenticated before sending a request', async () => {
  await withServer(async (options, requests) => {
    let calls = 0;
    await assert.rejects(openSession(options, async () => {
      calls += 1;
      throw new Error('provider rejected');
    }), (error) => {
      const prefix = '__databricks_error__:';
      assert.ok(error.message.startsWith(prefix), error.message);
      const detail = JSON.parse(error.message.slice(prefix.length));
      assert.equal(detail.code, 'Unauthenticated');
      assert.match(detail.message, /provider rejected/);
      return true;
    });
    assert.equal(calls, 1);
    assert.equal(requests.length, 0);
  });
});

test('external auth rejects conflicting credentials before calling the provider', async () => {
  await withServer(async (options, requests) => {
    let calls = 0;
    await assert.rejects(openSession({ ...options, token: 'unused' }, async () => {
      calls += 1;
      return [];
    }), (error) => {
      const prefix = '__databricks_error__:';
      assert.ok(error.message.startsWith(prefix), error.message);
      const detail = JSON.parse(error.message.slice(prefix.length));
      assert.equal(detail.code, 'InvalidArgument');
      assert.match(detail.message, /token/);
      return true;
    });
    assert.equal(calls, 0);
    assert.equal(requests.length, 0);
  });
});

test('an in-flight query keeps Node alive while its provider waits', async () => {
  await withServer(async (options, requests) => {
    const script = `
      const native = { exports: {} };
      process.dlopen(native, process.argv[1]);
      let calls = 0;
      const provider = async () => {
        if (++calls > 1) {
          console.log('provider waiting');
          await new Promise((resolve) => setTimeout(resolve, 300).unref());
          console.log('provider resolved');
        }
        return [{ name: 'Authorization', value: 'Bearer slow' }];
      };
      native.exports.openSession(JSON.parse(process.argv[2]), provider).then((connection) => {
        return connection.executeStatement('SELECT 1');
      }).catch(() => { console.log('query finished'); });
    `;
    const { stdout } = await promisify(execFile)(process.execPath, ['-e', script, binary, JSON.stringify(options)], { timeout: 10000 });
    assert.match(stdout, /provider waiting/);
    assert.match(stdout, /provider resolved/);
    assert.ok(requests.some((request) => request.url === '/api/2.0/sql/statements'));
  });
});

test('an idle external-auth connection does not keep Node alive', async () => {
  await withServer(async (options, requests) => {
    const script = `
      const native = { exports: {} };
      process.dlopen(native, process.argv[1]);
      native.exports.openSession(JSON.parse(process.argv[2]), async () => [
        { name: 'Authorization', value: 'Bearer idle' },
      ]).then((connection) => {
        global.connection = connection;
        console.log('opened');
      }).catch((error) => { console.error(error); process.exitCode = 1; });
    `;
    const { stdout } = await promisify(execFile)(process.execPath, ['-e', script, binary, JSON.stringify(options)], { timeout: 10000 });
    assert.match(stdout, /opened/);
    assert.ok(requests.some((request) => request.headers.authorization === 'Bearer idle'));
  });
});
