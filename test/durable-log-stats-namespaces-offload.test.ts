/**
 * Per-namespace durable-log S3 offload counters in `getStats()` (EB-584),
 * the observability half of the EB-579 child-log offload channel.
 *
 * `getStats().durableLog.namespaces` is one row per registered namespace,
 * in registration order — the child log's `offloadUploaded` /
 * `offloadFailed` / `s3Readbacks` / `s3ReadbackBytes` /
 * `s3ReadbackCacheHits`, so a tenant whose STS credentials expired shows
 * its own failures instead of hiding behind the root log's all-green
 * aggregates. A namespace with no child log (registered before the
 * durable log was enabled) reports all zeros — its topics fell back to
 * the root log, whose counters already cover them. The field is omitted
 * when no namespace is registered, so namespace-free snapshots are
 * byte-identical to before. Pure read-only snapshot: no new method, no
 * new audit action, no doctor rule change — and counts only, so no key,
 * endpoint, or client material ever appears here.
 *
 * EB-587 extended the same row with the child log's segment view and
 * retention counters (`topics` / `entries` / `segments` / `archived` /
 * `bytes` / `retentionEvicted` / `keyTtlEvicted` / `corruptSegments`),
 * so the expectations below track the full thirteen-field row; the
 * offload counters themselves are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-ns-offload-stats-'));

/** In-memory `RemoteSegmentS3Client` over a shared object store. */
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

/** `RemoteSegmentS3Client` whose uploads always fail (remote outage). */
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

/** The five offload counters of a log's stats, as the snapshot reports them. */
const offloadCounters = (log: DurableTopicLog) => {
  const s = log.stats();
  return {
    offloadUploaded: s.offloadUploaded,
    offloadFailed: s.offloadFailed,
    s3Readbacks: s.s3Readbacks,
    s3ReadbackBytes: s.s3ReadbackBytes,
    s3ReadbackCacheHits: s.s3ReadbackCacheHits,
  };
};

/** The eight segment/retention fields of a log's stats, as the snapshot reports them (EB-587). */
const segmentCounts = (log: DurableTopicLog) => {
  const s = log.stats();
  return {
    topics: s.topics,
    entries: s.entries,
    segments: s.segments,
    archived: s.archived,
    bytes: s.bytes,
    retentionEvicted: s.retentionEvicted,
    keyTtlEvicted: s.keyTtlEvicted,
    corruptSegments: s.corruptSegments,
    corruptArchives: s.corruptArchives,
    corruptLines: s.corruptLines,
    offsetEntries: s.offsetEntries,
    dedupEntries: s.dedupEntries,
    publishDedupEntries: s.publishDedupEntries,
  };
};

/** A namespace row whose child log never uploaded, failed, or read back. */
const ZERO_OFFLOAD = {
  offloadUploaded: 0,
  offloadFailed: 0,
  s3Readbacks: 0,
  s3ReadbackBytes: 0,
  s3ReadbackCacheHits: 0,
};

const ZERO_COUNTERS = {
  ...ZERO_OFFLOAD,
  topics: 0,
  entries: 0,
  segments: {},
  archived: 0,
  bytes: 0,
  retentionEvicted: 0,
  keyTtlEvicted: 0,
  corruptSegments: 0,
  corruptArchives: 0,
  corruptLines: 0,
  offsetEntries: 0,
  dedupEntries: 0,
  publishDedupEntries: 0,
};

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

/** The remote segment keys for the test logs. */
const childKey1 = 'durable-log-offload/t1/t1%2Forders.seg-1-5.jsonl.gz';
const rootKey1 = 'durable-log-offload/t.seg-1-5.jsonl.gz';
const t2Key1 = 'durable-log-offload/t2/t2%2Forders.seg-1-5.jsonl.gz';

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

test('child-log offload counts appear per namespace and mirror the child logs; the root log does not move', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = await pendingBus(store, failing, dir);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  const result = bus.triggerAllNamespacesDurableLogOffload('ops-oncall');
  assert.equal(result.uploaded, 2);

  // Counters are stable once the trigger completes — no background pass
  // retries the root log's still-pending segment — so the snapshot must
  // match each child log's own stats exactly.
  const expectedT1 = { ...offloadCounters(childLog(bus, 't1')), ...segmentCounts(childLog(bus, 't1')) };
  const expectedT2 = { ...offloadCounters(childLog(bus, 't2')), ...segmentCounts(childLog(bus, 't2')) };
  const durableLog = bus.getStats().durableLog!;
  assert.deepEqual(durableLog.namespaces, { t1: expectedT1, t2: expectedT2 });
  assert.equal(durableLog.namespaces!.t1.offloadUploaded, 1);
  assert.equal(durableLog.namespaces!.t2.offloadUploaded, 1);
  // Only the child logs moved: the root log's pending segment was never
  // touched, so the root counters stay at their pre-trigger values.
  assert.equal(durableLog.offloadUploaded, 0);
  assert.equal(logOf(bus).stats().offloadUploaded, 0);
});

test('a failing namespace reports its own offloadFailed while the sibling namespace and the root stay at zero', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const dir = freshDir();
  const bus = offloadBus(store, failing, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  // Only t1 seals a segment, so only its child log attempts (and fails)
  // an upload — t2 and the root log never touch the remote.
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await waitFor(() => childLog(bus, 't1').stats().offloadFailed > 0);

  const durableLog = bus.getStats().durableLog!;
  assert.ok(durableLog.namespaces!.t1.offloadFailed > 0);
  assert.deepEqual(durableLog.namespaces!.t2, ZERO_COUNTERS);
  assert.equal(durableLog.offloadFailed, 0);
  assert.equal(logOf(bus).stats().offloadFailed, 0);
});

test('no namespace registered: durableLog has no namespaces field', () => {
  const store = new Map<string, Uint8Array>();
  const bus = offloadBus(store, new SharedStoreS3(store));
  const durableLog = bus.getStats().durableLog!;
  assert.equal('namespaces' in durableLog, false);
});

test('a namespace child log with no offload reports zero offload counters', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.createNamespace('t1');
  bus.publish('t1/orders', { order: 1 });
  bus.publish('t1/orders', { order: 2 });
  const durableLog = bus.getStats().durableLog!;
  // The five offload counters stay zero — the segment counts for the
  // two published entries are live, and are covered by the EB-587 test
  // file (a namespace child log with no offload still shows its segment
  // counts), so this test no longer asserts the whole row.
  assert.deepEqual(offloadCounters(childLog(bus, 't1')), ZERO_OFFLOAD);
  assert.deepEqual(
    {
      offloadUploaded: durableLog.namespaces!.t1.offloadUploaded,
      offloadFailed: durableLog.namespaces!.t1.offloadFailed,
      s3Readbacks: durableLog.namespaces!.t1.s3Readbacks,
      s3ReadbackBytes: durableLog.namespaces!.t1.s3ReadbackBytes,
      s3ReadbackCacheHits: durableLog.namespaces!.t1.s3ReadbackCacheHits,
    },
    ZERO_OFFLOAD,
  );
  assert.equal(durableLog.offloadUploaded, 0);
});

test('the snapshot carries only counts — no keys, endpoints, or client material — and is a plain-data copy', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = await pendingBus(store, failing, dir);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  bus.triggerAllNamespacesDurableLogOffload('ops-oncall');
  const durableLog = bus.getStats().durableLog!;
  assert.deepEqual(Object.keys(durableLog.namespaces!.t1).sort(), [
    'archived',
    'bytes',
    'corruptArchives',
    'corruptLines',
    'corruptSegments',
    'dedupEntries',
    'entries',
    'keyTtlEvicted',
    'offloadFailed',
    'offloadUploaded',
    'offsetEntries',
    'publishDedupEntries',
    'retentionEvicted',
    's3ReadbackBytes',
    's3ReadbackCacheHits',
    's3Readbacks',
    'segments',
    'topics',
  ]);
  // A key names a remote object: it must never reach the snapshot.
  const json = JSON.stringify(durableLog.namespaces);
  assert.equal(json.includes(childKey1), false);
  assert.equal(json.includes(t2Key1), false);
  assert.equal(json.includes('durable-log-offload'), false);
  assert.equal(json.includes('endpoint'), false);
  assert.equal(json.includes('secret'), false);
  // Mutating the returned snapshot must not move the live counters.
  const uploaded = durableLog.namespaces!.t1.offloadUploaded;
  durableLog.namespaces!.t1.offloadUploaded = 99;
  assert.equal(bus.getStats().durableLog!.namespaces!.t1.offloadUploaded, uploaded);
});

test('a namespace registered before the durable log was enabled reports all zeros', () => {
  const bus = new EventBus({});
  bus.createNamespace('t1');
  const dir = freshDir();
  bus.setDurableLog(dir);
  // No child log exists for the early namespace — its topics fell back
  // to the root log — so the row is all zeros, not missing.
  assert.equal(
    (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> }).namespaceLogs.has('t1'),
    false,
  );
  const durableLog = bus.getStats().durableLog!;
  assert.deepEqual(durableLog.namespaces, { t1: ZERO_COUNTERS });
});
