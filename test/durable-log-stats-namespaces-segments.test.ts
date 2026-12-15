/**
 * Per-namespace durable-log segment and retention counts in `getStats()`
 * (EB-587), the observability half of the EB-584 offload-counts row.
 *
 * `getStats().durableLog.namespaces` already carried one row per
 * registered namespace with the child log's S3 offload counters
 * (EB-584); this item adds the same row's segment view and retention
 * counters — `topics` / `entries` / `segments` / `archived` / `bytes` /
 * `retentionEvicted` / `keyTtlEvicted` / `corruptSegments` — so an
 * operator can see which tenant is backing up or evicting without
 * opening the root log's aggregates. A namespace with no child log
 * (registered before the durable log was enabled) reports all zeros —
 * its topics fell back to the root log, whose counters already cover
 * them. The field is omitted when no namespace is registered, so
 * namespace-free snapshots are byte-identical to before. Pure
 * read-only snapshot: no new method, no new audit action, no doctor
 * rule change — and counts only, so no key, endpoint, or client
 * material ever appears here.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, type BusStats } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-ns-segment-stats-'));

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

/** A bus with segment rotation on its durable log. */
function rotationBus(dir?: string): EventBus {
  return new EventBus({
    durableLogDir: dir ?? freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
}

/** A plain-data copy of a per-topic segment view (never an alias of live state). */
const copySegments = (segments: Record<string, { live: number; segments: number; archived: number }>) =>
  Object.fromEntries(Object.entries(segments).map(([topic, view]) => [topic, { ...view }]));

/** The eight segment/retention fields of a log's stats, as the snapshot reports them. */
const segmentCounts = (log: DurableTopicLog) => {
  const s = log.stats();
  return {
    topics: s.topics,
    entries: s.entries,
    segments: copySegments(s.segments),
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

/** The eight segment/retention fields of a namespaces snapshot row. */
const rowSegmentCounts = (row: NonNullable<NonNullable<BusStats['durableLog']>['namespaces']>[string]) => ({
  topics: row.topics,
  entries: row.entries,
  segments: copySegments(row.segments),
  archived: row.archived,
  bytes: row.bytes,
  retentionEvicted: row.retentionEvicted,
  keyTtlEvicted: row.keyTtlEvicted,
  corruptSegments: row.corruptSegments,
  corruptArchives: row.corruptArchives,
  corruptLines: row.corruptLines,
  offsetEntries: row.offsetEntries,
  dedupEntries: row.dedupEntries,
  publishDedupEntries: row.publishDedupEntries,
});

const ZERO_ROW = {
  offloadUploaded: 0,
  offloadFailed: 0,
  s3Readbacks: 0,
  s3ReadbackBytes: 0,
  s3ReadbackCacheHits: 0,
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

test('child-log segment and retention counts appear per namespace and mirror the child logs; the root log does not move', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  // t1 seals one segment (5 archived entries), then takes 2 live ones —
  // so every one of the eight fields has a distinct live value to mirror.
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  childLog(bus, 't1').append({ seq: 6, topic: 't1/orders', at: 1007, payload: 6 });
  childLog(bus, 't1').append({ seq: 7, topic: 't1/orders', at: 1008, payload: 7 });

  const durableLog = bus.getStats().durableLog!;
  assert.deepEqual(rowSegmentCounts(durableLog.namespaces!.t1), segmentCounts(childLog(bus, 't1')));
  assert.deepEqual(rowSegmentCounts(durableLog.namespaces!.t2), segmentCounts(childLog(bus, 't2')));
  // The sealed segment is visible per tenant, with live entries on top.
  assert.equal(durableLog.namespaces!.t1.segments['t1/orders'].segments, 1);
  assert.equal(durableLog.namespaces!.t1.segments['t1/orders'].archived, 5);
  assert.equal(durableLog.namespaces!.t1.segments['t1/orders'].live, 2);
  assert.equal(durableLog.namespaces!.t1.archived, 5);
  assert.equal(durableLog.namespaces!.t1.entries, 2);
  assert.equal(durableLog.namespaces!.t1.topics, 1);
  assert.ok(durableLog.namespaces!.t1.bytes > 0);
  // The untouched sibling stays all zeros, and the root log — which
  // never saw a t1/t2 topic — does not move at all.
  assert.deepEqual(durableLog.namespaces!.t2, ZERO_ROW);
  assert.equal(durableLog.topics, 0);
  assert.equal(durableLog.entries, 0);
  assert.equal(durableLog.archived, 0);
  assert.equal(logOf(bus).stats().archived, 0);
});

test('no namespace registered: durableLog has no namespaces field', () => {
  const bus = rotationBus();
  const durableLog = bus.getStats().durableLog!;
  assert.equal('namespaces' in durableLog, false);
});

test('a namespace child log with no offload still shows its segment counts', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.createNamespace('t1');
  bus.publish('t1/orders', { order: 1 });
  bus.publish('t1/orders', { order: 2 });
  const durableLog = bus.getStats().durableLog!;
  // The complement of EB-584's all-zero offload row: the offload
  // counters stay zero, but the segment counts are live.
  assert.equal(durableLog.namespaces!.t1.topics, 1);
  assert.equal(durableLog.namespaces!.t1.entries, 2);
  assert.deepEqual(durableLog.namespaces!.t1.segments, {
    't1/orders': { live: 2, segments: 0, archived: 0 },
  });
  assert.equal(durableLog.namespaces!.t1.archived, 0);
  assert.ok(durableLog.namespaces!.t1.bytes > 0);
  assert.equal(durableLog.namespaces!.t1.offloadUploaded, 0);
  assert.equal(durableLog.namespaces!.t1.offloadFailed, 0);
  assert.equal(durableLog.namespaces!.t1.s3Readbacks, 0);
});

test('the snapshot carries only count keys — no endpoints, secrets, or client material', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);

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
  const json = JSON.stringify(durableLog.namespaces);
  assert.equal(json.includes('endpoint'), false);
  assert.equal(json.includes('secret'), false);
  assert.equal(json.includes('durable-log-offload'), false);
});

test('mutating the returned snapshot does not move the live counters', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  childLog(bus, 't1').append({ seq: 6, topic: 't1/orders', at: 1007, payload: 6 });

  const durableLog = bus.getStats().durableLog!;
  const live = rowSegmentCounts(durableLog.namespaces!.t1);
  durableLog.namespaces!.t1.entries = 99;
  durableLog.namespaces!.t1.archived = 99;
  durableLog.namespaces!.t1.bytes = 99;
  durableLog.namespaces!.t1.retentionEvicted = 99;
  durableLog.namespaces!.t1.segments['t1/orders'].live = 99;
  durableLog.namespaces!.t1.segments['t1/orders'].archived = 99;
  assert.deepEqual(
    rowSegmentCounts(bus.getStats().durableLog!.namespaces!.t1),
    live,
  );
  assert.deepEqual(
    rowSegmentCounts(bus.getStats().durableLog!.namespaces!.t1),
    segmentCounts(childLog(bus, 't1')),
  );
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
  assert.deepEqual(durableLog.namespaces, { t1: ZERO_ROW });
});
