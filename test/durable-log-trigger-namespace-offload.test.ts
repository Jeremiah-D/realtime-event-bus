/**
 * Manual durable-log S3 offload trigger for namespace child logs (EB-581),
 * the namespace twin of `triggerDurableLogOffload` (EB-570).
 *
 * `triggerNamespaceDurableLogOffload(namespace, actor?)` runs one
 * namespace's child log's `offloadNow()` synchronously and returns what
 * the pass did — `{ uploaded, failed, keys }` — so an operator can push
 * a namespace's sealed segments to S3 inside a maintenance window
 * instead of waiting for the child log's next background pass, and a
 * client swapped in by `setDurableLogSegmentOffloadClient` (EB-399,
 * fanned out to the child logs by EB-580) is walked at once instead of
 * from the next automatic pass. This closes the last step of the
 * rotate → archive → offload chain inside the namespace: after
 * `triggerNamespaceDurableLogSegmentRotation` (EB-575) seals a segment
 * and `triggerNamespaceDurableLogArchive` (EB-576) archives it, this
 * trigger uploads it. Only that namespace's child log offloads — the
 * root log and every other namespace's child log keep their pending
 * segments. The trigger is audited as
 * `durable_log_namespace_offload_triggered` (`{ namespace, uploaded,
 * failed }` — the keys are never recorded, since a key names a remote
 * object). A bus with no durable log, an unknown namespace, or a
 * namespace registered before the durable log was enabled (it has no
 * child log) refuses fail-closed; a child log constructed without
 * `durableLogSegmentOffload` returns the zero result (enable offload
 * live with `setDurableLogSegmentOffload`, EB-571 — a trigger on such
 * a bus is a harmless no-op, not an error). Segments the remote
 * manifest already knows are not re-pushed; a dry-run client only
 * rehearses; per-segment failures are counted in `failed` and retried
 * on the next trigger — the trigger never throws for a remote failure.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { DryRunS3Client, type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-ns-offload-trigger-'));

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
  bus.getSubscriptionAudit({ action: 'durable_log_namespace_offload_triggered' });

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

test('trigger uploads the namespace child sealed segment at once; the root log and the other namespace see zero new uploads; the audit records namespace and counts, never keys', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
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

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  const result = bus.triggerNamespaceDurableLogOffload('t1', 'ops-oncall');
  assert.deepEqual(result, { uploaded: 1, failed: 0, keys: [childKey1] });
  assert.ok(store.has(childKey1));
  assert.ok(store.has(childManifestKey));
  assert.ok(good.puts.includes(childKey1));
  assert.ok(good.puts.includes(childManifestKey));
  // Only t1 moved: the root log's and t2's pending segments were never
  // touched — no background pass fires after the swap, only the
  // trigger's own pass runs.
  assert.equal(store.has(rootKey1), false);
  assert.equal(store.has(rootManifestKey), false);
  assert.equal(store.has(t2Key1), false);
  assert.equal(store.has(t2ManifestKey), false);
  assert.ok(!good.puts.includes(rootKey1));
  assert.ok(!good.puts.includes(t2Key1));

  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, { namespace: 't1', uploaded: 1, failed: 0 });
  // A key names a remote object: it must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes(childKey1), false);
});

test('dry-run trigger rehearses only: keys are returned, nothing uploads, no manifest, no trim', async () => {
  const dir = freshDir();
  const dry = new DryRunS3Client();
  const bus = offloadBus(new Map<string, Uint8Array>(), dry, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  // The automatic pass already rehearsed once; the trigger re-runs it.
  const result = bus.triggerNamespaceDurableLogOffload('t1', 'ops-oncall');
  assert.deepEqual(result, { uploaded: 0, failed: 0, keys: [childKey1] });
  assert.equal(
    dry.operations.filter((op) => op.op === 'put' && op.key === childKey1).length,
    2,
  );
  assert.equal(
    dry.operations.some((op) => op.op === 'put' && op.key === childManifestKey),
    false,
  );
  assert.ok(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));
  assert.deepEqual(audit(bus)[0].detail, { namespace: 't1', uploaded: 0, failed: 0 });
});

test('bus without a durable log refuses; a bad actor refuses; an invalid or unknown namespace refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerNamespaceDurableLogOffload('t1'),
    /requires EventBusOptions.durableLogDir/,
  );
  const dir = freshDir();
  const logged = offloadBus(new Map<string, Uint8Array>(), new SharedStoreS3(new Map<string, Uint8Array>()), dir);
  logged.createNamespace('t1');
  assert.throws(
    () => logged.triggerNamespaceDurableLogOffload('t1', ''),
    RangeError,
  );
  assert.throws(
    () => logged.triggerNamespaceDurableLogOffload('', 'ops'),
    /non-empty string/,
  );
  assert.throws(
    () => logged.triggerNamespaceDurableLogOffload('t1/x', 'ops'),
    /must not contain "\/"/,
  );
  assert.throws(
    () => logged.triggerNamespaceDurableLogOffload('nope', 'ops'),
    /unknown namespace/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('a namespace registered before the durable log was enabled has no child log and refuses, while its topics still offload via the root trigger', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = new EventBus({});
  const ns = bus.createNamespace('t1');
  bus.setDurableLog(dir);
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 });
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
  assert.ok(failing.attempts.includes('durable-log-offload/t1%2Forders.seg-1-5.jsonl.gz'));
  assert.throws(
    () => bus.triggerNamespaceDurableLogOffload('t1'),
    /has no child log/,
  );
  assert.equal(audit(bus).length, 0);
  // The namespace's topics fell back to the root log, which the root
  // trigger already covers — offload them there instead.
  bus.setDurableLogSegmentOffloadClient(good);
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: ['durable-log-offload/t1%2Forders.seg-1-5.jsonl.gz'],
  });
  assert.ok(store.has('durable-log-offload/t1%2Forders.seg-1-5.jsonl.gz'));
});

test('a child log without offload returns the zero result and still audits', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  bus.createNamespace('t1');
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { namespace: 't1', uploaded: 0, failed: 0 });
});

test('remote failure is counted, not fatal, and the next trigger retries', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, failing, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);

  const first = bus.triggerNamespaceDurableLogOffload('t1');
  assert.deepEqual(first, { uploaded: 0, failed: 1, keys: [] });
  assert.equal(store.has(childKey1), false);
  assert.deepEqual(audit(bus)[0].detail, { namespace: 't1', uploaded: 0, failed: 1 });

  bus.setDurableLogSegmentOffloadClient(good);
  const second = bus.triggerNamespaceDurableLogOffload('t1');
  assert.deepEqual(second, { uploaded: 1, failed: 0, keys: [childKey1] });
  assert.ok(store.has(childKey1));
  assert.ok(store.has(childManifestKey));
  assert.deepEqual(audit(bus)[1].detail, { namespace: 't1', uploaded: 1, failed: 0 });

  // A second trigger right after the first reports zero: the manifest
  // already knows the segment, so nothing is re-pushed.
  const third = bus.triggerNamespaceDurableLogOffload('t1');
  assert.deepEqual(third, { uploaded: 0, failed: 0, keys: [] });
  assert.equal(audit(bus).length, 3);
  assert.deepEqual(audit(bus)[2].detail, { namespace: 't1', uploaded: 0, failed: 0 });
});

test('already-uploaded segments are not re-pushed by the trigger', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, a, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  assert.deepEqual(a.puts, [childKey1, childManifestKey]);

  const result = bus.triggerNamespaceDurableLogOffload('t1');
  assert.deepEqual(result, { uploaded: 0, failed: 0, keys: [] });
  assert.deepEqual(a.puts, [childKey1, childManifestKey]);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { namespace: 't1', uploaded: 0, failed: 0 });
});

test('the root trigger still skips the child log: it uploads only the root segment, and the namespace trigger then uploads the child one', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, failing, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(dir, logOf(bus), 't', 1);
  assert.ok(failing.attempts.includes(childKey1));
  assert.ok(failing.attempts.includes(rootKey1));

  bus.setDurableLogSegmentOffloadClient(good);
  // The root trigger walks only the root log — the child's sealed
  // segment stays pending until its own trigger runs.
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey1],
  });
  assert.ok(store.has(rootKey1));
  assert.equal(store.has(childKey1), false);
  assert.ok(!good.puts.includes(childKey1));

  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey1],
  });
  assert.ok(store.has(childKey1));
  assert.ok(store.has(childManifestKey));
});
