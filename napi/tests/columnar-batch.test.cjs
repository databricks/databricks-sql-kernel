// Copyright (c) 2026 Databricks, Inc.
// Licensed under the Apache License, Version 2.0.

// Run after `cargo build --locked`: node --test tests/columnar-batch.test.cjs.
// NAPI_TEST_BINARY can point to a shared target directory's debug library.
const assert = require('node:assert/strict');
const http = require('node:http');
const path = require('node:path');
const { test } = require('node:test');
const v8 = require('node:v8');
const vm = require('node:vm');

v8.setFlagsFromString('--expose-gc');
const gc = globalThis.gc ?? vm.runInNewContext('gc');

const binary = path.resolve(process.env.NAPI_TEST_BINARY || path.join(__dirname, '../target/debug/libdatabricks_sql_kernel_napi.so'));
const native = { exports: {} };
process.dlopen(native, binary);
const { openSession } = native.exports;

// Arrow IPC stream (arrow-rs StreamWriter, 8-byte alignment) of schema
// { id: Int32 (nullable), name: Utf8 (nullable) } and the three batches
// in BATCHES.
const ATTACHMENT = '/////6gAAAAQAAAAAAAKAAwACgAJAAQACgAAABAAAAAAAQQACAAIAAAABAAIAAAABAAAAAIAAABEAAAABAAAANT///8YAAAADAAAAAAAAQUQAAAAAAAAAAQABAAEAAAABAAAAG5hbWUAAAAAEAAUABAADgAPAAQAAAAIABAAAAAYAAAAIAAAAAAAAQIcAAAACAAMAAQACwAIAAAAIAAAAAAAAAEAAAAAAgAAAGlkAAD/////yAAAABAAAAAMABoAGAAXAAQACAAMAAAAIAAAADgAAAAAAAAAAAAAAAAAAAMEAAoAGAAMAAgABAAKAAAAPAAAABAAAAADAAAAAAAAAAAAAAACAAAAAwAAAAAAAAAAAAAAAAAAAAMAAAAAAAAAAQAAAAAAAAAAAAAABQAAAAAAAAAAAAAAAQAAAAAAAAAIAAAAAAAAAAwAAAAAAAAAGAAAAAAAAAABAAAAAAAAACAAAAAAAAAAEAAAAAAAAAAwAAAAAAAAAAQAAAAAAAAA/wAAAAAAAAABAAAAAgAAAAMAAAAAAAAABQAAAAAAAAAAAAAAAQAAAAEAAAAEAAAAYWNjYwAAAAD/////yAAAABAAAAAMABoAGAAXAAQACAAMAAAAIAAAADAAAAAAAAAAAAAAAAAAAAMEAAoAGAAMAAgABAAKAAAAPAAAABAAAAACAAAAAAAAAAAAAAACAAAAAgAAAAAAAAABAAAAAAAAAAIAAAAAAAAAAAAAAAAAAAAAAAAABQAAAAAAAAAAAAAAAQAAAAAAAAAIAAAAAAAAAAgAAAAAAAAAEAAAAAAAAAABAAAAAAAAABgAAAAAAAAADAAAAAAAAAAoAAAAAAAAAAQAAAAAAAAAAQAAAAAAAAAKAAAAAAAAAP8AAAAAAAAAAAAAAAIAAAAEAAAAAAAAAGRkw6kAAAAA/////8gAAAAQAAAADAAaABgAFwAEAAgADAAAACAAAABAAAAAAAAAAAAAAAAAAAADBAAKABgADAAIAAQACgAAADwAAAAQAAAABAAAAAAAAAAAAAAAAgAAAAQAAAAAAAAAAAAAAAAAAAAEAAAAAAAAAAEAAAAAAAAAAAAAAAUAAAAAAAAAAAAAAAEAAAAAAAAACAAAAAAAAAAQAAAAAAAAABgAAAAAAAAAAQAAAAAAAAAgAAAAAAAAABQAAAAAAAAAOAAAAAAAAAAGAAAAAAAAAP8AAAAAAAAAZAAAAGUAAABmAAAAZwAAAA4AAAAAAAAAAAAAAAAAAAABAAAAAwAAAAYAAAAAAAAAeHl5enp6AAD/////AAAAAA==';
const BATCHES = [
  [[1, 'a'], [2, null], [3, 'ccc']],
  [[10, 'dd'], [null, 'é']],
  [[100, null], [101, 'x'], [102, 'yy'], [103, 'zzz']],
];
const ROWS = BATCHES.flat().length;
// The same schema with `name` Dictionary<Int32, Utf8>: one dictionary
// message ['a', 'bb'], then the batches [[1, 'a'], [2, 'bb']] and
// [[3, 'bb'], [4, 'a']], which both use it.
const DICTIONARY_STREAM = {
  attachment: '/////9AAAAAQAAAAAAAKAAwACgAJAAQACgAAAAgAAAAAAQQAxP///wQAAAACAAAAdAAAABQAAAAQABgAFAAOAA8ABAAQAAgAEAAAADgAAAAsAAAAAAABBRAAAAAsAAAACAAIAAAABAAIAAAABAAAALj///8gAAAAAAAAAQAAAAAEAAQABAAAAAQAAABuYW1lAAAAABAAFAAQAA4ADwAEAAAACAAQAAAAGAAAACAAAAAAAAECHAAAAAgADAAEAAsACAAAACAAAAAAAAABAAAAAAIAAABpZAAA/////6gAAAAQAAAADAAYABYAFQAEAAgADAAAABwAAAAgAAAAAAAAAAAAAAAAAgQACAAKAAAABAAIAAAAEAAAAAAACgAYAAwACAAEAAoAAAAsAAAAEAAAAAIAAAAAAAAAAAAAAAEAAAACAAAAAAAAAAAAAAAAAAAAAAAAAAMAAAAAAAAAAAAAAAEAAAAAAAAACAAAAAAAAAAMAAAAAAAAABgAAAAAAAAAAwAAAAAAAAD/AAAAAAAAAAAAAAABAAAAAwAAAAAAAABhYmIAAAAAAP////+4AAAAEAAAAAwAGgAYABcABAAIAAwAAAAgAAAAIAAAAAAAAAAAAAAAAAAAAwQACgAYAAwACAAEAAoAAAA8AAAAEAAAAAIAAAAAAAAAAAAAAAIAAAACAAAAAAAAAAAAAAAAAAAAAgAAAAAAAAAAAAAAAAAAAAAAAAAEAAAAAAAAAAAAAAABAAAAAAAAAAgAAAAAAAAACAAAAAAAAAAQAAAAAAAAAAEAAAAAAAAAGAAAAAAAAAAIAAAAAAAAAP8AAAAAAAAAAQAAAAIAAAD/AAAAAAAAAAAAAAABAAAA/////7gAAAAQAAAADAAaABgAFwAEAAgADAAAACAAAAAgAAAAAAAAAAAAAAAAAAADBAAKABgADAAIAAQACgAAADwAAAAQAAAAAgAAAAAAAAAAAAAAAgAAAAIAAAAAAAAAAAAAAAAAAAACAAAAAAAAAAAAAAAAAAAAAAAAAAQAAAAAAAAAAAAAAAEAAAAAAAAACAAAAAAAAAAIAAAAAAAAABAAAAAAAAAAAQAAAAAAAAAYAAAAAAAAAAgAAAAAAAAA/wAAAAAAAAADAAAABAAAAP8AAAAAAAAAAQAAAAAAAAD/////AAAAAA==',
  rows: 4,
};

// Every statement on the mock server succeeds with `stream` (ATTACHMENT
// by default) inline.
async function withServer(run, stream = { attachment: ATTACHMENT, rows: ROWS }) {
  let statements = 0;
  const server = http.createServer((req, res) => {
    req.resume();
    res.setHeader('Content-Type', 'application/json');
    const route = `${req.method} ${new URL(req.url, 'http://localhost').pathname.replace(/\/$/, '')}`;
    let body = {};
    if (route === 'POST /api/2.0/sql/warehouses/0000000000000001/sessions') {
      body = { session_id: '00000000-0000-0000-0000-000000000001' };
    } else if (route === 'POST /api/2.0/sql/statements') {
      body = result(`stmt-${++statements}`, stream);
    } else if (route.startsWith('GET /api/2.0/sql/statements/')) {
      body = result(route.split('/').pop(), stream);
    }
    res.end(JSON.stringify(body));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const connection = await openSession({
      hostName: `http://127.0.0.1:${server.address().port}`,
      httpPath: '/sql/1.0/warehouses/0000000000000001',
      token: 'dapi-test',
      telemetryEnabled: false,
      retryMaxAttempts: 1,
      socketTimeoutMs: 2000,
    });
    try {
      await run(connection);
    } finally {
      await connection.close();
    }
  } finally {
    await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  }
}

function result(statementId, { attachment, rows }) {
  return {
    statement_id: statementId,
    status: { state: 'SUCCEEDED' },
    manifest: {
      format: 'ARROW_STREAM',
      schema: {
        column_count: 2,
        columns: [
          { name: 'id', type_name: 'INT', type_text: 'INT', position: 0 },
          { name: 'name', type_name: 'STRING', type_text: 'STRING', position: 1 },
        ],
      },
      total_chunk_count: 1,
      total_row_count: rows,
      truncated: false,
    },
    result: { chunk_index: 0, row_offset: 0, row_count: rows, attachment },
  };
}

// Both handle kinds that expose a result cursor.
const HANDLES = {
  Statement: (connection) => connection.executeStatement('SELECT id, name FROM t'),
  AsyncResultHandle: async (connection) => (await connection.submitStatement('SELECT id, name FROM t')).awaitResult(),
};

function isValid(array, i) {
  const validity = array.buffers[0];
  const bit = array.offset + i;
  return !validity || ((validity[bit >> 3] >> (bit & 7)) & 1) === 1;
}

// Reads a { id: Int32, name: Utf8 } batch through typed-array views over
// its buffers, as an Arrow reader in JS would.
function rowsOf(batch) {
  const [id, name] = batch.columns;
  const ids = new Int32Array(id.buffers[1].buffer, id.buffers[1].byteOffset, id.offset + id.length);
  const offsets = new Int32Array(name.buffers[1].buffer, name.buffers[1].byteOffset, name.offset + name.length + 1);
  return Array.from({ length: batch.numRows }, (_, i) => [
    isValid(id, i) ? ids[id.offset + i] : null,
    isValid(name, i) ? name.buffers[2].toString('utf8', offsets[name.offset + i], offsets[name.offset + i + 1]) : null,
  ]);
}

function assertKernelError(code) {
  return (error) => {
    const prefix = '__databricks_error__:';
    assert.ok(error.message.startsWith(prefix), error.message);
    assert.equal(JSON.parse(error.message.slice(prefix.length)).code, code);
    return true;
  };
}

async function collectGarbage(isDone) {
  for (let i = 0; i < 100 && !isDone(); i++) {
    gc();
    // Finalizers run on a later turn of the event loop.
    await new Promise(setImmediate);
  }
}

for (const [kind, open] of Object.entries(HANDLES)) {
  test(`${kind}: columnar batches follow the Arrow C Data Interface layout of the schema`, async () => {
    await withServer(async (connection) => {
      const handle = await open(connection);
      for (const expected of BATCHES) {
        const batch = await handle.fetchNextColumnarBatch();
        assert.equal(batch.numRows, expected.length);
        const [id, name] = batch.columns;
        assert.deepEqual([id.length, id.offset, id.nullCount, id.buffers.length, id.children], [expected.length, 0, expected.filter(([v]) => v === null).length, 2, []]);
        assert.deepEqual([name.length, name.offset, name.nullCount, name.buffers.length, name.children], [expected.length, 0, expected.filter(([, v]) => v === null).length, 3, []]);
        assert.equal('dictionary' in id || 'dictionary' in name, false);
        for (const buffer of [...id.buffers, ...name.buffers].filter(Boolean)) {
          assert.ok(Buffer.isBuffer(buffer));
          assert.equal(buffer.byteOffset, 0);
        }
        assert.deepEqual(rowsOf(batch), expected);
      }
      assert.equal(await handle.fetchNextColumnarBatch(), null);
    });
  });

  test(`${kind}: fetchNextBatch and fetchNextColumnarBatch advance one cursor`, async () => {
    await withServer(async (connection) => {
      const reference = await open(connection);
      const ipc = [];
      for (let batch; (batch = await reference.fetchNextBatch());) ipc.push(batch.ipcBytes);
      assert.equal(ipc.length, BATCHES.length);

      const mixed = await open(connection);
      assert.deepEqual(rowsOf(await mixed.fetchNextColumnarBatch()), BATCHES[0]);
      assert.deepEqual((await mixed.fetchNextBatch()).ipcBytes, ipc[1]);
      assert.deepEqual(rowsOf(await mixed.fetchNextColumnarBatch()), BATCHES[2]);
      assert.equal(await mixed.fetchNextBatch(), null);
      assert.equal(await mixed.fetchNextColumnarBatch(), null);
    });
  });
}

test('both fetch methods reject with InvalidStatementHandle after close()', async () => {
  await withServer(async (connection) => {
    const statement = await connection.executeStatement('SELECT id, name FROM t');
    await statement.close();
    await assert.rejects(statement.fetchNextBatch(), assertKernelError('InvalidStatementHandle'));
    await assert.rejects(statement.fetchNextColumnarBatch(), assertKernelError('InvalidStatementHandle'));

    const submitted = await connection.submitStatement('SELECT id, name FROM t');
    const handle = await submitted.awaitResult();
    await submitted.close();
    await assert.rejects(handle.fetchNextBatch(), assertKernelError('InvalidStatementHandle'));
    await assert.rejects(handle.fetchNextColumnarBatch(), assertKernelError('InvalidStatementHandle'));
  });
});

test('a write to one batch\'s dictionary does not reach a later batch', async () => {
  await withServer(async (connection) => {
    const statement = await connection.executeStatement('SELECT id, name FROM t');
    const first = (await statement.fetchNextColumnarBatch()).columns[1].dictionary;
    assert.equal(first.buffers[2].toString(), 'abb');
    first.buffers[2].fill('?');
    const second = (await statement.fetchNextColumnarBatch()).columns[1].dictionary;
    assert.equal(second.buffers[2].toString(), 'abb');
  }, DICTIONARY_STREAM);
});

test('a kept buffer stays valid after its batch, the statement and the session are gone', async () => {
  let kept;
  let collected = false;
  const registry = new FinalizationRegistry(() => { collected = true; });
  await withServer(async (connection) => {
    const statement = await connection.executeStatement('SELECT id, name FROM t');
    let batch = await statement.fetchNextColumnarBatch();
    // The id values sit at the start of the batch's native allocation,
    // which the allocator overwrites with its own bookkeeping once freed.
    kept = batch.columns[0].buffers[1];
    registry.register(batch.columns[1].buffers[2], 'name data');
    batch = null;
    // The kernel drops its own copy of the batch once it moves past it.
    while (await statement.fetchNextColumnarBatch());
    await statement.close();
  });
  await collectGarbage(() => collected);
  assert.ok(collected, 'the dropped batch was never collected');
  assert.deepEqual([...new Int32Array(kept.buffer, kept.byteOffset, 3)], [1, 2, 3]);
});
