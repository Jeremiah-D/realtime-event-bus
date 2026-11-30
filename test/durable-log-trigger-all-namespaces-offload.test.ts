/**
 * Manual durable-log S3 offload trigger for every namespace child log
 * at once (EB-583), the all-namespaces fan-out of
 * `triggerNamespaceDurableLogOffload` (EB-581).
 *
 * `triggerAllNamespacesDurableLogOffload(actor?)` runs each child
 * log's `offloadNow()` in namespace registration order and returns
 * what the passes did — `{ uploaded, failed, keys, namespaces }` —
 * where `namespaces` is one `{ namespace, uploaded, failed }` entry
 * per namespace that has a child log and `keys` is the union of the
 * keys the passes newly uploaded, so an operator can drain every
 * namespace's sealed segments to S3 inside a maintenance window —
 * before an STS rotation, an endpoint migration, or after
 * `setDurableLogSegmentOffloadClient` (EB-399, fanned out to the
 * child logs by EB-580) — with one call instead of one trigger per
 * namespace. Only the namespace child logs offload: the root log
 * keeps its pending segments (push them with
 * `triggerDurableLogOffload`, EB-570). A namespace registered before
 * the durable log was enabled has no child log and is skipped, not
 * refused — its topics fell back to the root log, which the root
 * trigger already covers (along EB-581). The trigger is audited as
 * `durable_log_all_namespaces_offload_triggered` (`{ uploaded,
 * failed, namespaces }` — the namespaces carry only prefixes and
 * counts, and the keys are never recorded, since a key names a
 * remote object). A bus with no namespaces records a zero result
 * and still audits; a bus with no durable log refuses fail-closed.
 * Segments the remote manifest already knows are not re-pushed; a
 * dry-run client only rehearses; per-segment failures are counted
 * in `failed` and retried on the next trigger — the trigger never
 * throws for a remote failure.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { DryRunS3Client, type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-all-ns-offload-trigger-'));

/** In-memory `RemoteSegmentS3Client` over a shared object store, with per-client call records. */
class SharedStoreS3 implements RemoteSegmentS3Client {
  readonly puts: string[] = [];
  readonly gets: string[] = [];
  private readonly store: Map<string, Uint8Array>;

  constructor(store: Map<string, Uint8Array>) {
    this.store = store;
  }

  putObject(key: string, body: Uint8Array): void {
    this.puts.push(key);
    this.store.set(key, Uint8Array.from(body));
  }

  getObject(key: string): Uint8Array | undefined {
    this.gets.push(key);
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
function offloadBus(store: Map<string, Uint8Array>, s3: RemoteSegmentS3Client, dir?: string): EventBus {
  return new EventBus({
    durableLogDir: dir ?? freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3, retainLocalSegments: 0 },
  });
}

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_all_namespaces_offload_triggered' });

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
  // EB-580 helper): with retain 0 the offload pass trims the `.gz`
  // the moment it uploads, so requiring it to be present would race
  // the trim and time out.
  await waitFor(
    () => segmentFiles(dir, '.jsonl.tmp').filter((f) => f.startsWith(prefix)).length === 0,
  );
}

/** The remote segment keys and the manifest keys for the test logs. */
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
  const bus = offloadBus(store, failing, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(dir, logOf(bus), 't', 1);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  // The automatic passes after archiving tried the failing client and
  // left all three segments pending: nothing reached the store.
  assert.ok(failing.attempts.includes(childKey1));
  assert.ok(failing.attempts.includes(rootKey1));
  assert.ok(failing.attempts.includes(t2Key1));
  assert.equal(store.has(childKey1), false);
  assert.equal(store.has(rootKey1), false);
  assert.equal(store.has(t2Key1), false);
  return bus;
}

test('trigger uploads every namespace child sealed segment at once; the root log sees zero new uploads', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = await pendingBus(store, failing, dir);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  const result = bus.triggerAllNamespacesDurableLogOffload('ops-oncall');
  assert.deepEqual(result, {
    uploaded: 2,
    failed: 0,
    keys: [childKey1, t2Key1],
    namespaces: [
      { namespace: 't1', uploaded: 1, failed: 0 },
      { namespace: 't2', uploaded: 1, failed: 0 },
    ],
  });
  assert.ok(store.has(childKey1));
  assert.ok(store.has(childManifestKey));
  assert.ok(store.has(t2Key1));
  assert.ok(store.has(t2ManifestKey));
  assert.ok(good.puts.includes(childKey1));
  assert.ok(good.puts.includes(t2Key1));
  // Only the child logs moved: the root log's pending segment was
  // never touched — no background pass fires after the swap, only the
  // trigger's own passes run.
  assert.equal(store.has(rootKey1), false);
  assert.equal(store.has(rootManifestKey), false);
  assert.ok(!good.puts.includes(rootKey1));
});

test('the audit detail carries per-namespace counts that sum to the totals, and never the keys', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = await pendingBus(store, failing, dir);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  const result = bus.triggerAllNamespacesDurableLogOffload('ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    uploaded: result.uploaded,
    failed: result.failed,
    namespaces: result.namespaces,
  });
  assert.deepEqual(audit(bus)[0].detail, {
    uploaded: 2,
    failed: 0,
    namespaces: [
      { namespace: 't1', uploaded: 1, failed: 0 },
      { namespace: 't2', uploaded: 1, failed: 0 },
    ],
  });
  // A key names a remote object: it must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes(childKey1), false);
  assert.equal(JSON.stringify(audit(bus)).includes(t2Key1), false);
});

test('a namespace registered before the durable log was enabled has no child log and is skipped, while its topics still offload via the root trigger', async () => {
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
  // The five records sealed seg-1-5 on the root log (the namespace's
  // topics fell back there); the automatic pass tried the failing
  // client and left it pending.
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
  // t1 has no child log and is skipped — only t2's entry appears —
  // and the root log's pending segment (t1's topics) is untouched.
  const result = bus.triggerAllNamespacesDurableLogOffload();
  assert.deepEqual(result, {
    uploaded: 1,
    failed: 0,
    keys: [t2Key1],
    namespaces: [{ namespace: 't2', uploaded: 1, failed: 0 }],
  });
  assert.ok(store.has(t2Key1));
  assert.equal(store.has(rootChildKey), false);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, {
    uploaded: 1,
    failed: 0,
    namespaces: [{ namespace: 't2', uploaded: 1, failed: 0 }],
  });

  // The namespace's topics fell back to the root log, which the root
  // trigger already covers — offload them there instead.
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootChildKey],
  });
  assert.ok(store.has(rootChildKey));
});

test('bus without a durable log refuses; a bad actor refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerAllNamespacesDurableLogOffload(),
    /requires EventBusOptions.durableLogDir/,
  );
  const dir = freshDir();
  const logged = offloadBus(new Map<string, Uint8Array>(), new SharedStoreS3(new Map<string, Uint8Array>()), dir);
  logged.createNamespace('t1');
  assert.throws(
    () => logged.triggerAllNamespacesDurableLogOffload(''),
    RangeError,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('a bus with no namespaces returns the zero result and still audits', () => {
  const bus = offloadBus(new Map<string, Uint8Array>(), new SharedStoreS3(new Map<string, Uint8Array>()));
  assert.deepEqual(bus.triggerAllNamespacesDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [],
    namespaces: [],
  });
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { uploaded: 0, failed: 0, namespaces: [] });
});

test('dry-run trigger rehearses only: keys are returned, nothing uploads, no manifest, no trim', async () => {
  const dir = freshDir();
  const dry = new DryRunS3Client();
  const bus = offloadBus(new Map<string, Uint8Array>(), dry, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  // The automatic passes already rehearsed once; the trigger re-runs them.
  const result = bus.triggerAllNamespacesDurableLogOffload('ops-oncall');
  assert.deepEqual(result, {
    uploaded: 0,
    failed: 0,
    keys: [childKey1, t2Key1],
    namespaces: [
      { namespace: 't1', uploaded: 0, failed: 0 },
      { namespace: 't2', uploaded: 0, failed: 0 },
    ],
  });
  assert.equal(
    dry.operations.filter((op) => op.op === 'put' && op.key === childKey1).length,
    2,
  );
  assert.equal(
    dry.operations.filter((op) => op.op === 'put' && op.key === t2Key1).length,
    2,
  );
  assert.equal(
    dry.operations.some((op) => op.op === 'put' && op.key === childManifestKey),
    false,
  );
  assert.equal(
    dry.operations.some((op) => op.op === 'put' && op.key === t2ManifestKey),
    false,
  );
  assert.ok(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));
  assert.ok(segmentFiles(childDir(dir, 't2'), '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));
  assert.deepEqual(audit(bus)[0].detail, {
    uploaded: 0,
    failed: 0,
    namespaces: [
      { namespace: 't1', uploaded: 0, failed: 0 },
      { namespace: 't2', uploaded: 0, failed: 0 },
    ],
  });
});

test('remote failure is counted per namespace, not fatal, and the next trigger retries; a second trigger after success is zero', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = await pendingBus(store, failing, dir);

  const first = bus.triggerAllNamespacesDurableLogOffload();
  assert.deepEqual(first, {
    uploaded: 0,
    failed: 2,
    keys: [],
    namespaces: [
      { namespace: 't1', uploaded: 0, failed: 1 },
      { namespace: 't2', uploaded: 0, failed: 1 },
    ],
  });
  assert.equal(store.has(childKey1), false);
  assert.equal(store.has(t2Key1), false);
  assert.deepEqual(audit(bus)[0].detail, {
    uploaded: 0,
    failed: 2,
    namespaces: [
      { namespace: 't1', uploaded: 0, failed: 1 },
      { namespace: 't2', uploaded: 0, failed: 1 },
    ],
  });

  bus.setDurableLogSegmentOffloadClient(good);
  const second = bus.triggerAllNamespacesDurableLogOffload();
  assert.deepEqual(second, {
    uploaded: 2,
    failed: 0,
    keys: [childKey1, t2Key1],
    namespaces: [
      { namespace: 't1', uploaded: 1, failed: 0 },
      { namespace: 't2', uploaded: 1, failed: 0 },
    ],
  });
  assert.ok(store.has(childKey1));
  assert.ok(store.has(t2Key1));
  assert.deepEqual(audit(bus)[1].detail, {
    uploaded: 2,
    failed: 0,
    namespaces: [
      { namespace: 't1', uploaded: 1, failed: 0 },
      { namespace: 't2', uploaded: 1, failed: 0 },
    ],
  });

  // A second trigger right after the first reports zero: the
  // manifests already know the segments, so nothing is re-pushed.
  const third = bus.triggerAllNamespacesDurableLogOffload();
  assert.deepEqual(third, {
    uploaded: 0,
    failed: 0,
    keys: [],
    namespaces: [
      { namespace: 't1', uploaded: 0, failed: 0 },
      { namespace: 't2', uploaded: 0, failed: 0 },
    ],
  });
  assert.equal(audit(bus).length, 3);
  assert.deepEqual(audit(bus)[2].detail, {
    uploaded: 0,
    failed: 0,
    namespaces: [
      { namespace: 't1', uploaded: 0, failed: 0 },
      { namespace: 't2', uploaded: 0, failed: 0 },
    ],
  });
});
