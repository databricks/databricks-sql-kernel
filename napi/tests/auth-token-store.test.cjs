// Copyright (c) 2026 Databricks, Inc.
// Licensed under the Apache License, Version 2.0.

// Run after `cargo build --locked`: node --test tests/auth-token-store.test.cjs.
// NAPI_TEST_BINARY can point to a shared target directory's debug library.
const assert = require('node:assert/strict');
const http = require('node:http');
const path = require('node:path');
const { test } = require('node:test');

const binary = path.resolve(process.env.NAPI_TEST_BINARY || path.join(__dirname, '../target/debug/libdatabricks_sql_kernel_napi.so'));
const native = { exports: {} };
process.dlopen(native, binary);
const { openSession, supportsU2MTokenStore } = native.exports;

const SESSION_ID = '00000000-0000-0000-0000-000000000001';

// Unsigned JWT carrying only `exp`: the kernel reads expiry without verifying the signature.
function jwt(exp) {
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
  return `${encode({ alg: 'none' })}.${encode({ exp })}.sig`;
}

const nowSeconds = () => Math.floor(Date.now() / 1000);

// One HTTP server plays both the OIDC token endpoint and the SQL endpoint. Both run on this
// process's event loop, so a refresh only completes if the JS thread is free while the kernel
// awaits the JS token-store callbacks.
async function withMockServer(run) {
  const tokenRequests = [];
  const sqlRequests = [];
  const server = http.createServer((req, res) => {
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
    });
    req.on('end', () => {
      res.setHeader('Content-Type', 'application/json');
      const self = `http://${req.headers.host}`;
      if (req.url === '/oidc/.well-known/oauth-authorization-server') {
        res.end(JSON.stringify({
          authorization_endpoint: `${self}/oidc/v1/authorize`,
          token_endpoint: `${self}/oidc/v1/token`,
        }));
        return;
      }
      if (req.url.startsWith('/oidc/v1/token')) {
        const form = Object.fromEntries(new URLSearchParams(body));
        tokenRequests.push({ form });
        res.end(JSON.stringify({
          access_token: jwt(nowSeconds() + 3600),
          refresh_token: 'refresh-2',
          token_type: 'Bearer',
          expires_in: 3600,
          scope: 'sql offline_access',
        }));
        return;
      }
      sqlRequests.push({ method: req.method, url: req.url, authorization: req.headers.authorization });
      res.end(JSON.stringify(req.method === 'POST' ? { session_id: SESSION_ID } : {}));
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const origin = `http://127.0.0.1:${server.address().port}`;
  const options = {
    hostName: origin,
    httpPath: '/sql/1.0/warehouses/0000000000000001',
    authMode: 'OAuthU2m',
    oauthClientId: 'test-client',
    oauthScopes: ['sql', 'offline_access'],
    oauthRedirectPort: 18030,
    tokenUrl: `${origin}/oidc/v1/token`,
    telemetryEnabled: false,
    retryMaxAttempts: 1,
    socketTimeoutMs: 5000,
  };
  try {
    await run({ options, origin, tokenRequests, sqlRequests });
  } finally {
    await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  }
}

test('the binding reports U2M token-store support', () => {
  assert.equal(supportsU2MTokenStore(), true);
});

test('an expired stored token is refreshed through the token endpoint and saved back, without a browser', async () => {
  await withMockServer(async ({ options, origin, tokenRequests, sqlRequests }) => {
    const loads = [];
    const saves = [];
    const storedAccess = jwt(nowSeconds() - 3600);
    const connection = await openSession(
      options,
      undefined,
      async (key) => {
        loads.push(key);
        // Yield to the event loop: the kernel must wait for this without blocking the JS thread.
        await new Promise((resolve) => setTimeout(resolve, 20));
        return JSON.stringify({ access_token: storedAccess, refresh_token: 'refresh-1', scopes: key.scopes });
      },
      async (entry) => {
        saves.push(entry);
      },
    );
    await connection.close();

    // The kernel loads before the browser decision and again before each refresh; every load
    // must carry the same `{host, clientId, scopes}` key.
    assert.ok(loads.length >= 1);
    for (const key of loads) {
      assert.deepEqual(key, { host: origin, clientId: 'test-client', scopes: ['sql', 'offline_access'] });
    }

    assert.equal(tokenRequests.length, 1);
    assert.equal(tokenRequests[0].form.grant_type, 'refresh_token');
    assert.equal(tokenRequests[0].form.refresh_token, 'refresh-1');

    assert.equal(saves.length, 1);
    assert.equal(saves[0].host, origin);
    assert.deepEqual(saves[0].scopes, ['sql', 'offline_access']);
    const saved = JSON.parse(saves[0].token);
    assert.equal(saved.refresh_token, 'refresh-2');
    assert.notEqual(saved.access_token, storedAccess);

    const sessionRequest = sqlRequests.find((r) => r.method === 'POST');
    assert.ok(sessionRequest, 'session was not opened');
    assert.equal(sessionRequest.authorization, `Bearer ${saved.access_token}`);
  });
});

test('a rejecting save does not fail an otherwise successful connection', async () => {
  await withMockServer(async ({ options, tokenRequests }) => {
    let saveCalls = 0;
    const connection = await openSession(
      options,
      undefined,
      async () => JSON.stringify({ access_token: jwt(nowSeconds() - 3600), refresh_token: 'refresh-1' }),
      async () => {
        saveCalls += 1;
        throw new Error('store is read-only');
      },
    );
    await connection.close();
    assert.equal(tokenRequests.length, 1);
    assert.equal(saveCalls, 1);
  });
});

test('token-store callbacks are rejected for a non-U2M auth mode', async () => {
  await withMockServer(async ({ options, sqlRequests }) => {
    await assert.rejects(
      openSession({ ...options, authMode: 'Pat', token: 'dapi-test', oauthClientId: undefined, oauthScopes: undefined, tokenUrl: undefined, oauthRedirectPort: undefined }, undefined, async () => null, async () => {}),
      (error) => {
        assert.match(error.message, /only supported for OAuth U2M authentication/);
        return true;
      },
    );
    assert.equal(sqlRequests.length, 0);
  });
});

test('token-store callbacks must be supplied together', async () => {
  await withMockServer(async ({ options, sqlRequests }) => {
    await assert.rejects(
      openSession(options, undefined, async () => null),
      (error) => {
        assert.match(error.message, /tokenLoad and tokenSave must be supplied together/);
        return true;
      },
    );
    assert.equal(sqlRequests.length, 0);
  });
});

test('token-store callbacks cannot be combined with the token cache', async () => {
  await withMockServer(async ({ options, sqlRequests }) => {
    await assert.rejects(
      openSession({ ...options, tokenCacheEnabled: true }, undefined, async () => null, async () => {}),
      (error) => {
        assert.match(error.message, /replace the token cache/);
        return true;
      },
    );
    assert.equal(sqlRequests.length, 0);
  });
});

test('token-store callbacks cannot be combined with a token cache passphrase', async () => {
  await withMockServer(async ({ options, sqlRequests }) => {
    await assert.rejects(
      openSession({ ...options, tokenCachePassphrase: 'secret' }, undefined, async () => null, async () => {}),
      (error) => {
        assert.match(error.message, /replace the token cache/);
        return true;
      },
    );
    assert.equal(sqlRequests.length, 0);
  });
});
