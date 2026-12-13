/**
 * Manual durable-log S3 offload trigger for the whole log at once
 * (EB-624): `triggerAllDurableLogOffload(actor?)` runs the root
 * log's `offloadNow()` first, then every namespace child log's in
 * registration order — the one-call combination of the root trigger
 * (EB-570) and the all-namespaces trigger (EB-583) — and returns
 * `{ uploaded, failed, keys, root, namespaces }`, audited once as
 * `durable_log_all_offload_triggered` with counts and prefixes
 * only, never the keys. A namespace registered before the durable
 * log was enabled has no child log and is skipped, its topics
 * having fallen back to the root log, which this trigger's root
 * pass already covers. A bus with no durable log refuses
 * fail-closed; dry-run only rehearses; per-segment failures are
 * counted in `failed` and retried on the next trigger.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { DryRunS3Client, type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-all-offload-trigger-'));

/** In-memory `RemoteSegmentS3Client` over a shared object store, with per-client call records. */
class SharedStoreS3 implements RemoteSegmentS3Client {
  readonly puts: string[] = [];
  private readonly store: Map<string, Uint8Array>;

  constructor(store: Map<string, Uint8Array>) {
    this.store = store;
  }

  putObject(key: string, body: Uint8Array): void {
    this.puts.push(key);
    this.store.set(key, Uint8Array.from(body));
  }

  getObject(key: string): Uint8Array | undefined {
    const body = this.store.get(key);
    return body === undefined ? undefined : Uint8Array.from(body);
  }

  headObject(key: string): boolean {
    return this.store.has(key);
  }

  listObjects(prefix: string): string[] {
    return [...this.store.keys()].filter((k) => k.startsWith(prefix)).sort();
  }

  deleteObject(key: string): void {
    this.store.delete(key);
  }
}

/** `RemoteSegmentS3Client` whose uploads always fail (remote outage), recording attempts. */
class FailingS3 implements RemoteSegmentS3Client {
  readonly attempts: string[] = [];

  putObject(key: string, _body: Uint8Array): void {
    this.attempts.push(key);
    throw new Error('remote unavailable');
  }

  getObject(_key: string): Uint8Array | undefined {
    return undefined;
  }

  headObject(_key: string): boolean {
    return false;
  }

  listObjects(_prefix: string): string[] {
    return [];
  }

  deleteObject(_key: string): void {}
}

/** Polls until `cond()` is true or the timeout elapses. */
async function waitFor(cond: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (cond()) return;
    if (Date.now() > deadline) throw new Error('timed out waiting for condition');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

const segmentFiles = (dir: string, ext: '.jsonl.gz' | '.jsonl.tmp') =>
  existsSync(dir) ? readdirSync(dir).filter((f) => f.endsWith(ext)) : [];

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

/** The bus's root durable log (private field, reached the way the other durable-log revision tests reach it). */
const logOf = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog;

/** One namespace's child log. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

/** A bus with S3 offload enabled on its durable log. */
function offloadBus(s3: RemoteSegmentS3Client, dir?: string): EventBus {
  return new EventBus({
    durableLogDir: dir ?? freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3, retainLocalSegments: 0 },
  });
}

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_all_offload_triggered' });

/** Appends 5 records to a log, then waits for the archive pass to seal the segment. */
async function archive(
  dir: string,
  log: DurableTopicLog,
  topic: string,
  fromSeq = 1,
): Promise<void> {
  for (let i = 0; i < 5; i += 1) {
    const seq = fromSeq + i;
    log.append({ seq, topic, at: 1000 + seq, payload: seq });
  }
  const prefix = `${encodeURIComponent(topic)}.seg-`;
  // Only the pending file's disappearance is waited on (along the
  // EB-583 helper): with retain 0 the offload pass trims the `.gz`
  // the moment it uploads, so requiring it to be present would race
  // the trim and time out.
  await waitFor(
    () => segmentFiles(dir, '.jsonl.tmp').filter((f) => f.startsWith(prefix)).length === 0,
  );
}

const childKey1 = 'durable-log-offload/t1/t1%2Forders.seg-1-5.jsonl.gz';
const childManifestKey = 'durable-log-offload/t1/manifest.json';
const rootKey1 = 'durable-log-offload/t.seg-1-5.jsonl.gz';
const rootManifestKey = 'durable-log-offload/manifest.json';
const t2Key1 = 'durable-log-offload/t2/t2%2Forders.seg-1-5.jsonl.gz';
const t2ManifestKey = 'durable-log-offload/t2/manifest.json';

/** Seals one segment on each child log and one on the root log, all left pending by a failing client. */
async function pendingBus(
  store: Map<string, Uint8Array>,
  failing: FailingS3,
  dir: string,
): Promise<EventBus> {
  const bus = offloadBus(failing, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(dir, logOf(bus), 't', 1);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  assert.ok(failing.attempts.includes(childKey1));
  assert.ok(failing.attempts.includes(rootKey1));
  assert.ok(failing.attempts.includes(t2Key1));
  assert.equal(store.has(childKey1), false);
  assert.equal(store.has(rootKey1), false);
  assert.equal(store.has(t2Key1), false);
  return bus;
}

test('one trigger uploads the root log and every namespace child log, root keys first', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = await pendingBus(store, failing, dir);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  const result = bus.triggerAllDurableLogOffload('ops-oncall');
  assert.deepEqual(result, {
    uploaded: 3,
    failed: 0,
    keys: [rootKey1, childKey1, t2Key1],
    root: { uploaded: 1, failed: 0 },
    namespaces: [
      { namespace: 't1', uploaded: 1, failed: 0 },
      { namespace: 't2', uploaded: 1, failed: 0 },
    ],
  });
  for (const key of [rootKey1, rootManifestKey, childKey1, childManifestKey, t2Key1, t2ManifestKey]) {
    assert.ok(store.has(key), key);
  }
  // The root pass ran before the child passes.
  assert.ok(good.puts.indexOf(rootKey1) < good.puts.indexOf(childKey1));
  assert.ok(good.puts.indexOf(childKey1) < good.puts.indexOf(t2Key1));
});

test('the audit detail carries root and per-namespace counts summing to the totals, and never the keys', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = await pendingBus(store, failing, dir);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  const result = bus.triggerAllDurableLogOffload('ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    uploaded: result.uploaded,
    failed: result.failed,
    root: result.root,
    namespaces: result.namespaces,
  });
  assert.deepEqual(audit(bus)[0].detail, {
    uploaded: 3,
    failed: 0,
    root: { uploaded: 1, failed: 0 },
    namespaces: [
      { namespace: 't1', uploaded: 1, failed: 0 },
      { namespace: 't2', uploaded: 1, failed: 0 },
    ],
  });
  for (const key of [rootKey1, childKey1, t2Key1]) {
    assert.equal(JSON.stringify(audit(bus)).includes(key), false);
  }
});

test('a namespace registered before the durable log was enabled is skipped, and its topics offload in the same call via the root pass', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = new EventBus({});
  const ns = bus.createNamespace('t1');
  bus.setDurableLog(dir);
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 });
  bus.createNamespace('t2');
  bus.setDurableLogSegmentOffload({ s3: failing, retainLocalSegments: 0 });
  for (let i = 0; i < 5; i += 1) ns.publish('orders', i);
  await waitFor(
    () =>
      segmentFiles(dir, '.jsonl.tmp').filter((f) => f.startsWith('t1%2Forders.seg-'))
        .length === 0,
  );
  const rootChildKey = 'durable-log-offload/t1%2Forders.seg-1-5.jsonl.gz';
  assert.ok(failing.attempts.includes(rootChildKey));
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  assert.ok(failing.attempts.includes(t2Key1));

  bus.setDurableLogSegmentOffloadClient(good);
  const result = bus.triggerAllDurableLogOffload();
  assert.deepEqual(result, {
    uploaded: 2,
    failed: 0,
    keys: [rootChildKey, t2Key1],
    root: { uploaded: 1, failed: 0 },
    namespaces: [{ namespace: 't2', uploaded: 1, failed: 0 }],
  });
  assert.ok(store.has(rootChildKey));
  assert.ok(store.has(t2Key1));
  assert.equal(audit(bus).length, 1);
});

test('bus without a durable log refuses; a bad actor refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerAllDurableLogOffload(),
    /requires EventBusOptions.durableLogDir/,
  );
  const logged = offloadBus(new SharedStoreS3(new Map<string, Uint8Array>()));
  logged.createNamespace('t1');
  assert.throws(() => logged.triggerAllDurableLogOffload(''), RangeError);
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('a bus with no namespaces still runs the root pass and audits with an empty namespaces list', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(failing, dir);
  await archive(dir, logOf(bus), 't', 1);
  assert.ok(failing.attempts.includes(rootKey1));

  bus.setDurableLogSegmentOffloadClient(good);
  assert.deepEqual(bus.triggerAllDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey1],
    root: { uploaded: 1, failed: 0 },
    namespaces: [],
  });
  assert.ok(store.has(rootKey1));
  assert.deepEqual(audit(bus)[0].detail, {
    uploaded: 1,
    failed: 0,
    root: { uploaded: 1, failed: 0 },
    namespaces: [],
  });
});

test('dry-run trigger rehearses root and children only: keys returned, nothing uploads, no manifest, no trim', async () => {
  const dir = freshDir();
  const dry = new DryRunS3Client();
  const bus = offloadBus(dry, dir);
  bus.createNamespace('t1');
  await archive(dir, logOf(bus), 't', 1);
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);

  const result = bus.triggerAllDurableLogOffload('ops-oncall');
  assert.deepEqual(result, {
    uploaded: 0,
    failed: 0,
    keys: [rootKey1, childKey1],
    root: { uploaded: 0, failed: 0 },
    namespaces: [{ namespace: 't1', uploaded: 0, failed: 0 }],
  });
  assert.equal(dry.operations.filter((op) => op.op === 'put' && op.key === rootKey1).length, 2);
  assert.equal(dry.operations.filter((op) => op.op === 'put' && op.key === childKey1).length, 2);
  assert.equal(dry.operations.some((op) => op.op === 'put' && op.key === rootManifestKey), false);
  assert.equal(dry.operations.some((op) => op.op === 'put' && op.key === childManifestKey), false);
  assert.ok(segmentFiles(dir, '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));
  assert.ok(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));
});

test('remote failure is counted per log, not fatal, and the next trigger retries; a trigger after success is zero', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = await pendingBus(store, failing, dir);

  assert.deepEqual(bus.triggerAllDurableLogOffload(), {
    uploaded: 0,
    failed: 3,
    keys: [],
    root: { uploaded: 0, failed: 1 },
    namespaces: [
      { namespace: 't1', uploaded: 0, failed: 1 },
      { namespace: 't2', uploaded: 0, failed: 1 },
    ],
  });
  assert.deepEqual(audit(bus)[0].detail, {
    uploaded: 0,
    failed: 3,
    root: { uploaded: 0, failed: 1 },
    namespaces: [
      { namespace: 't1', uploaded: 0, failed: 1 },
      { namespace: 't2', uploaded: 0, failed: 1 },
    ],
  });

  bus.setDurableLogSegmentOffloadClient(good);
  assert.deepEqual(bus.triggerAllDurableLogOffload(), {
    uploaded: 3,
    failed: 0,
    keys: [rootKey1, childKey1, t2Key1],
    root: { uploaded: 1, failed: 0 },
    namespaces: [
      { namespace: 't1', uploaded: 1, failed: 0 },
      { namespace: 't2', uploaded: 1, failed: 0 },
    ],
  });

  // The manifests already know the segments: nothing is re-pushed.
  assert.deepEqual(bus.triggerAllDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [],
    root: { uploaded: 0, failed: 0 },
    namespaces: [
      { namespace: 't1', uploaded: 0, failed: 0 },
      { namespace: 't2', uploaded: 0, failed: 0 },
    ],
  });
  assert.equal(audit(bus).length, 3);
});

test('a bus without offload configured returns the zero result for every log and still audits', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  bus.createNamespace('t1');
  assert.deepEqual(bus.triggerAllDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [],
    root: { uploaded: 0, failed: 0 },
    namespaces: [{ namespace: 't1', uploaded: 0, failed: 0 }],
  });
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, {
    uploaded: 0,
    failed: 0,
    root: { uploaded: 0, failed: 0 },
    namespaces: [{ namespace: 't1', uploaded: 0, failed: 0 }],
  });
});
