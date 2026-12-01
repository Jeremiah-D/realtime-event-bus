/**
 * Single-namespace durable-log S3 offload local-retain segment count live
 * revision (EB-590).
 *
 * `reviseNamespaceDurableLogRetainLocalSegments(namespace, retain, actor?)`
 * retunes how many newest archived segments of one namespace's child log
 * stay local after upload — without restarting the bus and without moving
 * the root log or any sibling namespace. Tightening trims local segments
 * to the new bound at once (least-recently-used first, only segments the
 * remote manifest confirms as uploaded); loosening governs from the next
 * offload pass. A count of 0 keeps nothing local; `Infinity` restores
 * full retention (the construction default). The revision is a no-op
 * with no audit when the count is unchanged, refuses fail-closed with
 * no durable log, an unknown namespace, a namespace with no child log,
 * a child log without offload, or an illegal count, and is audited as
 * `durable_log_namespace_retain_local_segments_revised`
 * (`{ namespace, retainLocalSegments, oldRetainLocalSegments }` —
 * `Infinity` recorded as `null`).
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { DryRunS3Client, type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-retain-local-seg-rev-namespace-'));

/** In-memory `RemoteSegmentS3Client`. */
class CountingMemoryS3 implements RemoteSegmentS3Client {
  readonly objects = new Map<string, Uint8Array>();

  putObject(key: string, body: Uint8Array): void {
    this.objects.set(key, Uint8Array.from(body));
  }

  getObject(key: string): Uint8Array | undefined {
    const body = this.objects.get(key);
    return body === undefined ? undefined : Uint8Array.from(body);
  }

  headObject(key: string): boolean {
    return this.objects.has(key);
  }

  listObjects(prefix: string): string[] {
    return [...this.objects.keys()].filter((k) => k.startsWith(prefix)).sort();
  }

  deleteObject(key: string): void {
    this.objects.delete(key);
  }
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

const hasSegment = (dir: string, segId: string) =>
  segmentFiles(dir, '.jsonl.gz').some((f) => f.includes(`.seg-${segId}.`));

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
function offloadBus(
  mem: CountingMemoryS3 | DryRunS3Client,
  extra: { retainLocalSegments?: number } = {},
  dir?: string,
): EventBus {
  return new EventBus({
    durableLogDir: dir ?? freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3: mem, ...extra },
  });
}

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_namespace_retain_local_segments_revised' });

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
  await waitFor(
    () => segmentFiles(dir, '.jsonl.tmp').filter((f) => f.startsWith(prefix)).length === 0,
  );
}

/** Waits until the log's segment is trimmed locally (uploaded, then deleted with retain 0/1). */
async function waitForTrimmed(dir: string, segId: string): Promise<void> {
  await waitFor(
    () => !segmentFiles(dir, '.jsonl.gz').some((f) => f.includes(`.seg-${segId}.`)),
  );
}

/** The parsed remote manifest stored under `key`, or `undefined` when absent. */
const manifestOf = (store: Map<string, Uint8Array>, key: string) => {
  const raw = store.get(key);
  if (raw === undefined) return undefined;
  return JSON.parse(Buffer.from(raw).toString('utf8')) as {
    v: number;
    segments: { topic: string; segmentId: string; key: string }[];
  };
};

/** Waits until the remote manifest at `key` lists `count` segments. */
async function waitForManifest(store: Map<string, Uint8Array>, key: string, count: number): Promise<void> {
  await waitFor(() => manifestOf(store, key)?.segments.length === count);
}

const OLD_PREFIX = 'durable-log-offload';
const childManifest = (ns: string) => `${OLD_PREFIX}/${ns}/manifest.json`;
const rootManifest = `${OLD_PREFIX}/manifest.json`;

test('target namespace tightening trims to the new bound; sibling and root segments and counts are untouched', async () => {
  const mem = new CountingMemoryS3();
  const dir = freshDir();
  const bus = offloadBus(mem, {}, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 6);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 6);
  await archive(dir, logOf(bus), 't', 1);
  await archive(dir, logOf(bus), 't', 6);
  // The automatic pass uploads every sealed segment; wait until each
  // manifest confirms both, so the trim has something to confirm.
  await waitForManifest(mem.objects, childManifest('t1'), 2);
  await waitForManifest(mem.objects, childManifest('t2'), 2);
  await waitForManifest(mem.objects, rootManifest, 2);
  assert.equal(hasSegment(childDir(dir, 't1'), '1-5'), true);
  assert.equal(hasSegment(childDir(dir, 't1'), '6-10'), true);

  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 1, 'ops-oncall');

  // Only the target child log moves: its oldest confirmed segment is
  // trimmed at once, its live count drops, and the audit records it.
  assert.equal(childLog(bus, 't1').currentRetainLocalSegments(), 1);
  assert.equal(hasSegment(childDir(dir, 't1'), '1-5'), false);
  assert.equal(hasSegment(childDir(dir, 't1'), '6-10'), true);
  // The sibling namespace keeps both local segments and its count.
  assert.equal(childLog(bus, 't2').currentRetainLocalSegments(), Infinity);
  assert.equal(hasSegment(childDir(dir, 't2'), '1-5'), true);
  assert.equal(hasSegment(childDir(dir, 't2'), '6-10'), true);
  // The root log keeps both local segments and its count.
  assert.equal(logOf(bus).currentRetainLocalSegments(), Infinity);
  assert.equal(bus.getStats().durableLog.retainLocalSegments, Infinity);
  assert.equal(hasSegment(dir, '1-5'), true);
  assert.equal(hasSegment(dir, '6-10'), true);
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    namespace: 't1',
    retainLocalSegments: 1,
    oldRetainLocalSegments: null,
  });
});

test('loosening governs from the next offload pass: the next segment stays local under the new bound', async () => {
  const mem = new CountingMemoryS3();
  const dir = freshDir();
  const bus = offloadBus(mem, { retainLocalSegments: 1 }, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 6);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 6);
  // Retain 1 trimmed the oldest segment of each child log on upload.
  await waitForTrimmed(childDir(dir, 't1'), '1-5');
  await waitForTrimmed(childDir(dir, 't2'), '1-5');
  assert.equal(hasSegment(childDir(dir, 't1'), '6-10'), true);
  assert.equal(hasSegment(childDir(dir, 't2'), '6-10'), true);

  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 2, 'ops-oncall');
  assert.equal(childLog(bus, 't1').currentRetainLocalSegments(), 2);
  // The sibling and the root keep the old bound.
  assert.equal(childLog(bus, 't2').currentRetainLocalSegments(), 1);
  assert.equal(logOf(bus).currentRetainLocalSegments(), 1);
  assert.equal(audit(bus).length, 1);

  // The next offload pass governs with the loosened bound: the third
  // segment archives and 6-10 is still local afterwards.
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 11);
  await waitForManifest(mem.objects, childManifest('t1'), 3);
  assert.equal(hasSegment(childDir(dir, 't1'), '6-10'), true);
  assert.equal(hasSegment(childDir(dir, 't1'), '11-15'), true);
  // The sibling was never loosened: its oldest segment stays trimmed.
  assert.equal(hasSegment(childDir(dir, 't2'), '1-5'), false);
  assert.equal(hasSegment(childDir(dir, 't2'), '6-10'), true);
});

test('bus without a durable log, unknown namespace, namespace without a child log, child log without offload, illegal values, and a bad actor all refuse with no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 1),
    /requires EventBusOptions\.durableLogDir to be set/,
  );
  const noOffload = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  noOffload.createNamespace('t1');
  assert.throws(
    () => noOffload.reviseNamespaceDurableLogRetainLocalSegments('t1', 1),
    /requires EventBusOptions\.durableLogSegmentOffload to be set/,
  );

  const mem = new CountingMemoryS3();
  const logged = offloadBus(mem, { retainLocalSegments: 2 });
  logged.createNamespace('t1');
  assert.throws(
    () => logged.reviseNamespaceDurableLogRetainLocalSegments('nope', 1, 'ops'),
    /unknown namespace "nope"/,
  );
  assert.throws(
    () => logged.reviseNamespaceDurableLogRetainLocalSegments('', 1, 'ops'),
    /namespace prefix must be a non-empty string/,
  );
  assert.throws(
    () => logged.reviseNamespaceDurableLogRetainLocalSegments('t1', 1, ''),
    RangeError,
  );
  for (const bad of [-1, 1.5, Number.NaN, '4', -Infinity, null, undefined, {}]) {
    assert.throws(
      () => logged.reviseNamespaceDurableLogRetainLocalSegments('t1', bad as never),
      RangeError,
    );
  }

  // A namespace registered before the durable log was enabled has no
  // child log: its topics fall back to the root log, which the full
  // revision already covers, so the single-namespace revision refuses.
  const early = new EventBus({});
  early.createNamespace('early');
  early.setDurableLog(freshDir());
  early.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 });
  early.setDurableLogSegmentOffload(
    { s3: new CountingMemoryS3(), keyPrefix: OLD_PREFIX },
    'ops-oncall',
  );
  assert.throws(
    () => early.reviseNamespaceDurableLogRetainLocalSegments('early', 1, 'ops'),
    /was registered before the durable log was enabled and has no child log/,
  );

  // The failed calls left the live counts and the audit untouched.
  assert.equal(childLog(logged, 't1').currentRetainLocalSegments(), 2);
  assert.equal(logOf(logged).currentRetainLocalSegments(), 2);
  assert.equal(audit(logged).length, 0);
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(noOffload).length, 0);
  assert.equal(
    early.getSubscriptionAudit({ action: 'durable_log_namespace_retain_local_segments_revised' }).length,
    0,
  );

  logged.reviseNamespaceDurableLogRetainLocalSegments('t1', 1, 'ops');
  assert.equal(childLog(logged, 't1').currentRetainLocalSegments(), 1);
  assert.equal(audit(logged).length, 1);
});

test('a revision identical to the current count is a no-op with no audit', () => {
  const mem = new CountingMemoryS3();
  const bus = offloadBus(mem, { retainLocalSegments: 2 });
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 2, 'ops-oncall');
  assert.equal(audit(bus).length, 0);
  assert.equal(childLog(bus, 't1').currentRetainLocalSegments(), 2);
  assert.equal(logOf(bus).currentRetainLocalSegments(), 2);

  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 1, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 1, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(childLog(bus, 't1').currentRetainLocalSegments(), 1);
  assert.equal(logOf(bus).currentRetainLocalSegments(), 2);
});

test('dry-run revision only rehearses: the live count moves, no local segment is trimmed', async () => {
  const dir = freshDir();
  const dry = new DryRunS3Client();
  const bus = offloadBus(dry, {}, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 6);
  assert.equal(hasSegment(childDir(dir, 't1'), '1-5'), true);
  assert.equal(hasSegment(childDir(dir, 't1'), '6-10'), true);

  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 0, 'ops-oncall');
  assert.equal(childLog(bus, 't1').currentRetainLocalSegments(), 0);
  // The value moved, but no local segment was deleted.
  assert.equal(hasSegment(childDir(dir, 't1'), '1-5'), true);
  assert.equal(hasSegment(childDir(dir, 't1'), '6-10'), true);
  assert.equal(childLog(bus, 't1').stats().offloadFailed, 0);
  assert.equal(logOf(bus).currentRetainLocalSegments(), Infinity);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, {
    namespace: 't1',
    retainLocalSegments: 0,
    oldRetainLocalSegments: null,
  });
});

test('audit detail is exact with null for Infinity, and the root log is never audited by a namespace revision', () => {
  const mem = new CountingMemoryS3();
  const bus = offloadBus(mem);
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 2, 'ops-lead');
  assert.deepEqual(audit(bus)[0].detail, {
    namespace: 't1',
    retainLocalSegments: 2,
    oldRetainLocalSegments: null,
  });
  assert.equal(bus.getStats().durableLog.retainLocalSegments, Infinity);
  // Revising back to Infinity records null for the new value.
  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', Infinity);
  assert.deepEqual(audit(bus)[1].detail, {
    namespace: 't1',
    retainLocalSegments: null,
    oldRetainLocalSegments: 2,
  });
  assert.equal(audit(bus).length, 2);
  assert.equal(childLog(bus, 't1').currentRetainLocalSegments(), Infinity);
  assert.equal(bus.getStats().durableLog.retainLocalSegments, Infinity);
  // A namespace revision never writes the full-revision audit action.
  assert.deepEqual(
    bus.getSubscriptionAudit({ action: 'durable_log_retain_local_segments_revised' }),
    [],
  );
});
