import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import test, { type TestContext } from 'node:test';
import { createBackupDestinationRecord } from '../shared/backup-schema';
import { BackupTransferRunner } from '../src/durable/backup-transfer-runner';
import { ensureStorageSchema } from '../src/services/storage-schema';
import { pendingBackupSlot, saveBackupSettings } from '../src/services/backup-config';
import { StorageService } from '../src/services/storage';
import type { Env } from '../src/types';

const start = Date.parse('2026-06-01T19:00:00Z');
const minute = 60_000;

async function fixture(t: TestContext, attachments = false) {
  t.mock.timers.enable({ apis: ['Date'], now: start });
  const db = new DatabaseSync(':memory:');
  t.after(() => db.close());
  const env = {
    JWT_SECRET: crypto.randomUUID(),
    DB: {
      prepare(sql: string) {
        const statement = db.prepare(sql);
        let args: any[] = [];
        return {
          bind(...values: any[]) { args = values; return this; },
          async run() { return statement.run(...args); },
          async first() { return statement.get(...args); },
          async all() { return { results: statement.all(...args) }; },
        };
      },
    },
  } as unknown as Env;
  await ensureStorageSchema(env.DB);
  const storage = new StorageService(env.DB);
  const target = createBackupDestinationRecord('webdav', 1, { timezone: 'Asia/Shanghai' });
  target.schedule.enabled = true;
  target.schedule.retentionCount = null;
  target.includeAttachments = attachments;
  target.destination = {
    baseUrl: 'https://backup.example.test', remotePath: 'test', username: 'test', password: crypto.randomUUID(),
  };
  await saveBackupSettings(storage, env, { destinations: [target] });
  if (attachments) {
    db.exec(`
      INSERT INTO users (id,email,master_password_hash,key,kdf_type,kdf_iterations,security_stamp,created_at,updated_at)
      VALUES ('u','u@example.test','fake','fake',0,600000,'fake','2026','2026');
      INSERT INTO ciphers (id,user_id,type,data,created_at,updated_at) VALUES ('c','u',1,'{}','2026','2026');
      INSERT INTO attachments (id,cipher_id,file_name,size,size_name) VALUES ('a','c','test',7,'7 B');
    `);
  }
  const durable = new Map<string, unknown>();
  const state = { storage: {
    async get(key: string) { return structuredClone(durable.get(key)); },
    async put(key: string, value: unknown) { durable.set(key, structuredClone(value)); },
    async delete(key: string) { return durable.delete(key); },
  } } as unknown as DurableObjectState;
  const calls: string[] = [];
  let uploaded: Uint8Array | null = null;
  const remote = { put: 201, index: 522, blobBytes: 7, corrupt: false, head: 200 };
  t.mock.method(globalThis, 'fetch', async (url: string, options: RequestInit) => {
    assert.equal(new URL(url).hostname, 'backup.example.test');
    const method = options.method;
    const zip = url.endsWith('.zip');
    calls.push(method + (zip ? ' zip' : ' object'));
    if (method === 'MKCOL') return new Response(null, { status: 405 });
    if (method === 'GET' && !zip) return new Response(null, { status: remote.index });
    if (method === 'HEAD' && !zip) return new Response(null, { headers: { 'Content-Length': String(remote.blobBytes) } });
    if (method === 'PUT' && zip) {
      uploaded = new Uint8Array(options.body as Uint8Array);
      if (remote.corrupt) uploaded[0] ^= 1;
      return new Response(null, { status: remote.put });
    }
    if (method === 'HEAD' && zip && uploaded) return new Response(null, {
      status: remote.head, headers: { 'Content-Length': String(uploaded.byteLength) },
    });
    if (method === 'GET' && zip && uploaded) return new Response(uploaded);
    throw new Error('Unexpected request');
  });
  async function tick(minutes: number) {
    t.mock.timers.setTime(start + minutes * minute);
    // New instance on every tick to exercise persistence across eviction.
    const runner = new BackupTransferRunner(state, env);
    const result = await runner.fetch(new Request('https://backup-transfer/internal/run-scheduled-backups', { method: 'POST' }));
    return result.status;
  }
  function events() {
    return db.prepare('SELECT action,metadata FROM audit_logs ORDER BY rowid').all()
      .map(row => ({ action: row.action, ...JSON.parse(String(row.metadata)) }));
  }
  return { target, storage, remote, calls, events, tick };
}

test('persistent outage is bounded across repeated scans and restarts', async t => {
  const f = await fixture(t, true);
  f.remote.blobBytes = 3;
  for (const time of [0, 1, 2, 3, 4, 5, 10, 15, 20, 25, 30, 35, 55, 60]) {
    assert.equal(await f.tick(time), [0, 10, 30].includes(time) ? 500 : 200);
  }
  assert.deepEqual(f.events().map(e => e.scheduledAttempt), [1, 2, 3]);
  assert.ok(f.events().every(e => e.action === 'admin.backup.remote.scheduled.failed' && e.failedStage === 'attachment_stat'));
  assert.ok(!f.calls.includes('PUT zip'));
  assert.equal(await f.tick(24 * 60), 500);
  assert.equal(f.events().at(-1).scheduledAttempt, 1);
});

test('502 followed by index 522 can recover only with matching attachment and verified ZIP', async t => {
  const f = await fixture(t, true);
  f.remote.put = 502;
  f.remote.head = 404;
  assert.equal(await f.tick(0), 500);
  assert.equal(await f.tick(5), 200);
  f.remote.put = 201;
  f.remote.head = 200;
  assert.equal(await f.tick(10), 200);
  assert.equal(await f.tick(30), 200);
  const [failure, success] = f.events();
  assert.equal(f.events().length, 2);
  assert.equal(failure.failedStage, 'archive_upload');
  assert.equal(success.action, 'admin.backup.remote.scheduled');
  assert.equal(success.attachmentIndexFallback, true);
  assert.equal(success.uploadVerificationAttempts, 1);
  assert.equal(success.uploadVerificationMethod, 'metadata');
  assert.equal(success.scheduledAttempt, 2);
  assert.ok(!f.calls.includes('PUT object'));
  assert.ok(f.calls.includes('HEAD object'));
});

test('ambiguous PUT needs byte-for-byte readback even when size matches', async t => {
  const f = await fixture(t);
  f.remote.put = 502;
  f.remote.corrupt = true;
  assert.equal(await f.tick(0), 500);
  f.remote.corrupt = false;
  assert.equal(await f.tick(10), 200);
  assert.equal(f.events()[1].uploadVerificationMethod, 'byte_compare');
  assert.equal(f.calls.filter(c => c === 'GET zip').length, 2);
  assert.ok(!f.calls.some(c => c.startsWith('DELETE')));
});

test('authentication failures are terminal and never treated as missing data', async t => {
  const f = await fixture(t, true);
  f.remote.index = 401;
  assert.equal(await f.tick(0), 500);
  assert.equal(await f.tick(1), 200);
  assert.equal(await f.tick(10), 200);
  assert.deepEqual(f.calls, ['GET object']);
  assert.equal(f.events()[0].failedStage, 'attachment_index_read');
});

test('no unrequested catch-up; cross-midnight slot respects success and enabled flag', async t => {
  const f = await fixture(t);
  assert.equal(await f.tick(10), 200);
  assert.deepEqual(f.events(), []);
  f.target.schedule.startTime = '23:55';
  const next = new Date('2026-06-01T16:05:00Z');
  assert.equal(pendingBackupSlot(f.target, next), next.getTime() - 10 * minute);
  f.target.runtime.lastSuccessAt = next.toISOString();
  assert.equal(pendingBackupSlot(f.target, next), null);
  f.target.runtime.lastSuccessAt = null;
  f.target.schedule.enabled = false;
  assert.equal(pendingBackupSlot(f.target, next), null);
});
