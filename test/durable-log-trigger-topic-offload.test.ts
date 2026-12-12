/**
 * Manual durable-log S3 offload trigger for one topic alone (EB-623),
 * the topic twin of `triggerDurableLogOffload` (EB-570),
 * `triggerNamespaceDurableLogOffload` (EB-581), and
 * `triggerAllNamespacesDurableLogOffload` (EB-583).
 *
 * `triggerTopicDurableLogOffload(topic, actor?)` runs the topic's own
 * log's `offloadNow(topic)` synchronously and returns what the pass
 * did — `{ uploaded, failed, keys }` — so an operator who just
 * repaired one topic's independent offload channel
 * (`setTopicDurableLogSegmentOffload`, EB-618) can retry that topic's
 * sealed segments at once instead of re-walking the whole log or
 * namespace. Only that topic's archived segments move: sibling topics
 * keep their pending segments and their local copies (the local trim
 * is scoped to the topic too), and the logs the topic does not belong
 * to are untouched. A namespaced topic offloads from its namespace's
 * child log, under its EB-618 override channel when one is installed,
 * else the log-global channel. The trigger is audited as
 * `durable_log_topic_offload_triggered` (`{ topic, uploaded, failed }`
 * — the keys are never recorded, since a key names a remote object).
 * A bus with no durable log and an empty topic refuse fail-closed; a
 * topic with no archived segment, a topic whose offload channel is
 * disabled, or a bus constructed without `durableLogSegmentOffload`
 * returns the zero result and still audits. Segments the remote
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

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-topic-offload-trigger-'));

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

/** `RemoteSegmentS3Client` whose manifest reads fail (trim deferral), recording nothing. */
class ManifestDownS3 implements RemoteSegmentS3Client {
  putObject(_key: string, _body: Uint8Array): void {
    throw new Error('remote unavailable');
  }

  getObject(_key: string): Uint8Array | undefined {
    throw new Error('remote unavailable');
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

const hasLocalSegment = (dir: string, topic: string, segId: string) =>
  segmentFiles(dir, '.jsonl.gz').some((f) =>
    f.startsWith(`${encodeURIComponent(topic)}.seg-${segId}.`),
  );

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

/** The bus's root durable log (private field, reached the way the other durable-log tests reach it). */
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
  bus.getSubscriptionAudit({ action: 'durable_log_topic_offload_triggered' });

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
  // EB-581 helper): with retain 0 the offload pass trims the `.gz`
  // the moment it uploads, so requiring it to be present would race
  // the trim and time out.
  await waitFor(
    () => segmentFiles(dir, '.jsonl.tmp').filter((f) => f.startsWith(prefix)).length === 0,
  );
}

const ordersKey = 'durable-log-offload/orders.seg-1-5.jsonl.gz';
const billingKey = 'durable-log-offload/billing.seg-1-5.jsonl.gz';
const rootManifestKey = 'durable-log-offload/manifest.json';
const childOrdersKey = 'durable-log-offload/t1/t1%2Forders.seg-1-5.jsonl.gz';
const childManifestKey = 'durable-log-offload/t1/manifest.json';

test('trigger uploads only the named topic; the sibling segment stays pending and local; the audit records topic and counts, never keys', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(failing, dir);
  await archive(dir, logOf(bus), 'orders', 1);
  await archive(dir, logOf(bus), 'billing', 1);
  // The automatic passes tried the failing client and left both
  // segments pending: nothing reached the store.
  assert.ok(failing.attempts.includes(ordersKey));
  assert.ok(failing.attempts.includes(billingKey));
  assert.equal(store.size, 0);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  const result = bus.triggerTopicDurableLogOffload('orders', 'ops-oncall');
  assert.deepEqual(result, { uploaded: 1, failed: 0, keys: [ordersKey] });
  assert.ok(store.has(ordersKey));
  assert.ok(store.has(rootManifestKey));
  // Only orders moved: billing was never walked, and its local copy
  // was not trimmed either (retain 0 trims only what the pass owns).
  assert.equal(store.has(billingKey), false);
  assert.ok(!good.puts.includes(billingKey));
  assert.equal(hasLocalSegment(dir, 'orders', '1-5'), false);
  assert.equal(hasLocalSegment(dir, 'billing', '1-5'), true);

  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, { topic: 'orders', uploaded: 1, failed: 0 });
  // A key names a remote object: it must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes(ordersKey), false);
});

test('a namespaced topic offloads from its namespace child log; the root log is untouched', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(failing, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(dir, logOf(bus), 'orders', 1);
  assert.ok(failing.attempts.includes(childOrdersKey));
  assert.ok(failing.attempts.includes(ordersKey));

  bus.setDurableLogSegmentOffloadClient(good);
  const result = bus.triggerTopicDurableLogOffload('t1/orders');
  assert.deepEqual(result, { uploaded: 1, failed: 0, keys: [childOrdersKey] });
  assert.ok(store.has(childOrdersKey));
  assert.ok(store.has(childManifestKey));
  assert.equal(store.has(ordersKey), false);
  assert.equal(store.has(rootManifestKey), false);
  assert.deepEqual(audit(bus)[0].detail, { topic: 't1/orders', uploaded: 1, failed: 0 });
});

test('a topic with an EB-618 override channel uploads under its own prefix; the sibling on the broken global channel stays pending', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(failing, dir);
  await archive(dir, logOf(bus), 'orders', 1);
  await archive(dir, logOf(bus), 'billing', 1);
  assert.equal(store.size, 0);

  // The repair: orders gets its own working channel. The trigger
  // retries orders alone under the override's prefix — billing,
  // still on the broken global channel, is not dragged through.
  bus.setTopicDurableLogSegmentOffload(
    'orders',
    { s3: good, keyPrefix: 'orders-own', retainLocalSegments: 0 },
    'ops-oncall',
  );
  const ownKey = 'orders-own/orders.seg-1-5.jsonl.gz';
  const result = bus.triggerTopicDurableLogOffload('orders', 'ops-oncall');
  assert.deepEqual(result, { uploaded: 1, failed: 0, keys: [ownKey] });
  assert.ok(store.has(ownKey));
  assert.ok(store.has('orders-own/manifest.json'));
  assert.equal(store.has(ordersKey), false);
  assert.equal(store.has(billingKey), false);
  assert.equal(store.has(rootManifestKey), false);
  assert.equal(hasLocalSegment(dir, 'billing', '1-5'), true);
  assert.deepEqual(audit(bus)[0].detail, { topic: 'orders', uploaded: 1, failed: 0 });
});

test('a topic with nothing archived returns the zero result and still audits', () => {
  const store = new Map<string, Uint8Array>();
  const bus = offloadBus(new SharedStoreS3(store));
  assert.deepEqual(bus.triggerTopicDurableLogOffload('never-seen'), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.equal(store.size, 0);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { topic: 'never-seen', uploaded: 0, failed: 0 });
});

test('a topic whose offload channel is disabled returns the zero result; its segment stays local', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(failing, dir);
  await archive(dir, logOf(bus), 'orders', 1);
  bus.setTopicDurableLogSegmentOffload('orders', null, 'ops-oncall');
  bus.setDurableLogSegmentOffloadClient(good);

  assert.deepEqual(bus.triggerTopicDurableLogOffload('orders'), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.equal(store.size, 0);
  assert.equal(hasLocalSegment(dir, 'orders', '1-5'), true);
  assert.deepEqual(audit(bus)[0].detail, { topic: 'orders', uploaded: 0, failed: 0 });
});

test('bus without a durable log refuses; an empty topic refuses; a bad actor refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerTopicDurableLogOffload('orders'),
    /requires EventBusOptions.durableLogDir/,
  );
  const logged = offloadBus(new SharedStoreS3(new Map<string, Uint8Array>()));
  assert.throws(() => logged.triggerTopicDurableLogOffload(''), /non-empty string/);
  assert.throws(() => logged.triggerTopicDurableLogOffload('orders', ''), RangeError);
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('dry-run trigger rehearses only the named topic: keys returned, nothing uploads, no manifest, no trim', async () => {
  const dir = freshDir();
  const dry = new DryRunS3Client();
  const bus = offloadBus(dry, dir);
  await archive(dir, logOf(bus), 'orders', 1);
  await archive(dir, logOf(bus), 'billing', 1);
  // The automatic passes already rehearsed orders twice (its own
  // archive pass, then billing's whole-log pass — a dry run writes
  // no manifest, so every pass re-rehearses) and billing once; the
  // trigger re-runs only orders.
  const result = bus.triggerTopicDurableLogOffload('orders', 'ops-oncall');
  assert.deepEqual(result, { uploaded: 0, failed: 0, keys: [ordersKey] });
  assert.equal(
    dry.operations.filter((op) => op.op === 'put' && op.key === ordersKey).length,
    3,
  );
  assert.equal(
    dry.operations.filter((op) => op.op === 'put' && op.key === billingKey).length,
    1,
  );
  assert.equal(
    dry.operations.some((op) => op.op === 'put' && op.key === rootManifestKey),
    false,
  );
  assert.equal(hasLocalSegment(dir, 'orders', '1-5'), true);
  assert.deepEqual(audit(bus)[0].detail, { topic: 'orders', uploaded: 0, failed: 0 });
});

test('remote failure is counted, not fatal, and the next trigger retries; an uploaded segment is not re-pushed', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(failing, dir);
  await archive(dir, logOf(bus), 'orders', 1);

  const first = bus.triggerTopicDurableLogOffload('orders');
  assert.deepEqual(first, { uploaded: 0, failed: 1, keys: [] });
  assert.equal(store.has(ordersKey), false);
  assert.deepEqual(audit(bus)[0].detail, { topic: 'orders', uploaded: 0, failed: 1 });

  bus.setDurableLogSegmentOffloadClient(good);
  const second = bus.triggerTopicDurableLogOffload('orders');
  assert.deepEqual(second, { uploaded: 1, failed: 0, keys: [ordersKey] });
  assert.ok(store.has(ordersKey));
  assert.deepEqual(audit(bus)[1].detail, { topic: 'orders', uploaded: 1, failed: 0 });

  // The manifest already knows the segment: nothing is re-pushed.
  const third = bus.triggerTopicDurableLogOffload('orders');
  assert.deepEqual(third, { uploaded: 0, failed: 0, keys: [] });
  assert.equal(audit(bus).length, 3);
  assert.deepEqual(audit(bus)[2].detail, { topic: 'orders', uploaded: 0, failed: 0 });
});

test('a bus without offload returns the zero result and still audits', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.deepEqual(bus.triggerTopicDurableLogOffload('orders'), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { topic: 'orders', uploaded: 0, failed: 0 });
});

test('the local trim is scoped to the named topic: a manifested sibling keeps its local copy until its own pass', async () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3: good, retainLocalSegments: Infinity },
  });
  await archive(dir, logOf(bus), 'orders', 1);
  await archive(dir, logOf(bus), 'billing', 1);
  // Both segments are manifested remote; retain Infinity keeps both
  // local copies.
  assert.ok(store.has(ordersKey));
  assert.ok(store.has(billingKey));
  assert.equal(hasLocalSegment(dir, 'orders', '1-5'), true);
  assert.equal(hasLocalSegment(dir, 'billing', '1-5'), true);

  // Tighten both topics to retain 0 while manifest reads are down:
  // the immediate trim is deferred (fail-soft, EB-613), so both
  // manifested local copies survive into the next pass.
  bus.setDurableLogSegmentOffloadClient(new ManifestDownS3());
  bus.setTopicDurableLogRetainLocalSegments('orders', 0);
  bus.setTopicDurableLogRetainLocalSegments('billing', 0);
  assert.equal(hasLocalSegment(dir, 'orders', '1-5'), true);
  assert.equal(hasLocalSegment(dir, 'billing', '1-5'), true);

  // The orders-scoped pass trims orders only — billing's manifested
  // local copy, in the very same manifest, is not this pass's to
  // delete.
  bus.setDurableLogSegmentOffloadClient(good);
  assert.deepEqual(bus.triggerTopicDurableLogOffload('orders'), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.equal(hasLocalSegment(dir, 'orders', '1-5'), false);
  assert.equal(hasLocalSegment(dir, 'billing', '1-5'), true);

  assert.deepEqual(bus.triggerTopicDurableLogOffload('billing'), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.equal(hasLocalSegment(dir, 'billing', '1-5'), false);
});
