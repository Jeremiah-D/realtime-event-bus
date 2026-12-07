/**
 * Per-topic durable-log S3 readback-cache bounds live revision (EB-617).
 *
 * `setTopicDurableLogReadbackCache(topic, patch, actor?)` installs one
 * concrete topic's own readback-cache bounds — how many remotely-pulled
 * segments (`readbackCacheMaxSegments`) and how many downloaded bytes
 * (`readbackCacheMaxBytes`) the local LRU cache may hold for that topic
 * — without moving any sibling topic or the live global bounds.
 * `undefined` clears the override and the topic falls back to the live
 * global bounds. A partial revision moves only the fields provided, the
 * rest keep their in-force values (the topic's override, else the live
 * global bounds). Tightening prunes that topic's cached segments at
 * once (least-recently-used first); loosening governs from the next
 * insert. Either bound 0 disables that topic's cache; a single segment
 * larger than the byte bound is never cached. The revision fans out to
 * the root log and every namespace child log with offload installed
 * (EB-579 — a child log without offload has nothing to retune), and a
 * namespace registered later opens with the live bus mapping. A bus
 * without `durableLogDir`, or constructed without
 * `durableLogSegmentOffload`, refuses fail-closed (the EB-361 dual
 * gates); illegal values fail closed with the live overrides and the
 * audit log untouched; an identical revision, a patch with neither
 * field, or clearing a topic that holds no override is a no-op with no
 * audit. Audited as `topic_durable_log_readback_cache_revised` (topic
 * and old/new bounds, `null` when cleared — the first revision of a
 * topic reports the live global bounds as its previous bounds, since
 * that is what the topic was following). The revision is live-only — a
 * restart clears every per-topic override.
 *
 * DIVERGENCE from EB-615, pinned by the tests below: a per-topic
 * entry/age/dedup/retain/key-compaction/readback-cache override pins
 * the topic against later global moves (EB-612/613/614/616), but a
 * per-topic segment-rotation override does NOT — a full
 * `setDurableLogSegmentRotation` clears every per-topic rotation
 * override (the EB-591 per-namespace precedent: the global move resets
 * divergence). A global `setDurableLogReadbackCache` therefore moves
 * only the topics without an override, and never clears a per-topic
 * readback-cache override.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DurableTopicLog } from '../src/durablelog.ts';
import { EventBus } from '../src/bus.ts';
import type { RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-topic-readback-cache-'));

const DEFAULT_SEGMENTS = 16;
const DEFAULT_BYTES = 64 * 1024 * 1024;

/** In-memory `RemoteSegmentS3Client` with per-key download counting. */
class CountingMemoryS3 implements RemoteSegmentS3Client {
  readonly objects = new Map<string, Uint8Array>();
  private readonly getObjectCalls = new Map<string, number>();

  putObject(key: string, body: Uint8Array): void {
    this.objects.set(key, Uint8Array.from(body));
  }

  getObject(key: string): Uint8Array | undefined {
    this.getObjectCalls.set(key, (this.getObjectCalls.get(key) ?? 0) + 1);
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

  /** Downloads served for `key` so far. */
  gets(key: string): number {
    return this.getObjectCalls.get(key) ?? 0;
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
  readdirSync(dir).filter((f) => f.endsWith(ext));

const hasSegment = (dir: string, topic: string, segId: string) =>
  segmentFiles(dir, '.jsonl.gz').some((f) => f.includes(`${topic}.seg-${segId}.`));

/** Appends 5 records for one topic and waits for the archive pass to seal the segment. */
async function archiveTopicSegment(
  dir: string,
  log: DurableTopicLog,
  topic: string,
  fromSeq: number,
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

/** Archives one segment for a topic, offloads it, and waits for the local copy to be trimmed. */
async function archiveAndOffloadTopic(
  dir: string,
  log: DurableTopicLog,
  topic: string,
  fromSeq: number,
): Promise<void> {
  await archiveTopicSegment(dir, log, topic, fromSeq);
  log.offloadNow();
  const segId = `${fromSeq}-${fromSeq + 4}`;
  await waitFor(() => !hasSegment(dir, topic, segId));
}

/** The remote key for one archived segment. */
const keyFor = (topic: string, segId: string) =>
  `durable-log-offload/${topic}.seg-${segId}.jsonl.gz`;

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'topic_durable_log_readback_cache_revised' });

/** The bus's root log, for seeding archived segments directly. */
const rootLog = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog;

/** The live per-topic override on the root log itself. */
const liveRootOverride = (bus: EventBus, topic: string) =>
  rootLog(bus).topicReadbackCache(topic);

/** The readback-cache bounds in force for one topic on the root log itself. */
const liveRootEffective = (bus: EventBus, topic: string) =>
  rootLog(bus).currentTopicReadbackCacheLimits(topic);

/** The live per-topic override on one namespace's child log. */
const liveChildOverride = (bus: EventBus, prefix: string, topic: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .topicReadbackCache(topic);

/** The bounds in force for one topic on one namespace's child log. */
const liveChildEffective = (bus: EventBus, prefix: string, topic: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .currentTopicReadbackCacheLimits(topic);

/** A bus with S3 offload enabled on its durable log. */
function offloadBus(
  mem: CountingMemoryS3,
  extra: { readbackCacheMaxSegments?: number; readbackCacheMaxBytes?: number } = {},
): { bus: EventBus; dir: string } {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3: mem, retainLocalSegments: 0, ...extra },
  });
  return { bus, dir };
}

/** Pulls every archived segment of one topic into the readback cache (a full archived replay). */
function pullTopic(log: DurableTopicLog, topic: string): void {
  log.readSince(topic, 0, { includeArchived: true });
}

test('DurableTopicLog.setTopicReadbackCacheLimits stores, returns the previous override, and clears', () => {
  const mem = new CountingMemoryS3();
  const log = DurableTopicLog.open({
    dir: freshDir(),
    segmentRotation: { maxEntriesPerSegment: 5 },
    segmentOffload: { s3: mem, retainLocalSegments: 0 },
  });
  assert.equal(log.topicReadbackCache('t'), undefined);
  assert.deepEqual(log.currentTopicReadbackCacheLimits('t'), {
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.equal(
    log.setTopicReadbackCacheLimits('t', {
      readbackCacheMaxSegments: 4,
      readbackCacheMaxBytes: 1024,
    }),
    undefined,
  );
  assert.deepEqual(log.topicReadbackCache('t'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 1024,
  });
  assert.deepEqual(log.currentTopicReadbackCacheLimits('t'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 1024,
  });
  assert.deepEqual(log.currentTopicReadbackCacheLimits('other'), {
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.deepEqual(
    log.setTopicReadbackCacheLimits('t', {
      readbackCacheMaxSegments: 2,
      readbackCacheMaxBytes: 512,
    }),
    { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: 1024 },
  );
  assert.deepEqual(log.setTopicReadbackCacheLimits('t', undefined), {
    readbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: 512,
  });
  assert.equal(log.topicReadbackCache('t'), undefined);
  assert.deepEqual(log.currentTopicReadbackCacheLimits('t'), {
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  // Illegal values refuse and leave the live override untouched.
  for (const bad of [
    { readbackCacheMaxSegments: -1, readbackCacheMaxBytes: 1024 },
    { readbackCacheMaxSegments: 1.5, readbackCacheMaxBytes: 1024 },
    { readbackCacheMaxSegments: Number.NaN, readbackCacheMaxBytes: 1024 },
    { readbackCacheMaxSegments: '4', readbackCacheMaxBytes: 1024 },
    { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: -1 },
    { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: 2.5 },
    { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: Number.NaN },
    { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: '1024' },
  ]) {
    assert.throws(() => log.setTopicReadbackCacheLimits('t', bad as never), RangeError);
  }
  assert.equal(log.topicReadbackCache('t'), undefined);
  assert.deepEqual(log.currentReadbackCacheLimits(), {
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
});

test('DurableTopicLog.setTopicReadbackCacheLimits refuses a log without offload', () => {
  const log = DurableTopicLog.open({
    dir: freshDir(),
    segmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.equal(log.currentReadbackCacheLimits(), undefined);
  assert.equal(log.currentTopicReadbackCacheLimits('t'), undefined);
  assert.throws(
    () =>
      log.setTopicReadbackCacheLimits('t', {
        readbackCacheMaxSegments: 1,
        readbackCacheMaxBytes: 1024,
      }),
    /requires segmentOffload to be enabled/,
  );
  assert.equal(log.topicReadbackCache('t'), undefined);
});

test('setTopicDurableLogReadbackCache requires durableLogDir and offload; bad actor and empty topic refuse', () => {
  const mem = new CountingMemoryS3();
  // No durable log at all.
  const noLog = new EventBus({});
  assert.throws(
    () => noLog.setTopicDurableLogReadbackCache('t', { readbackCacheMaxSegments: 1 }),
    /requires EventBusOptions\.durableLogDir to be set/,
  );
  assert.throws(
    () => noLog.setTopicDurableLogReadbackCache('t', { readbackCacheMaxSegments: 1 }, ''),
    /actor must be a non-empty string/,
  );
  assert.equal(noLog.getTopicDurableLogReadbackCache('t'), undefined);
  assert.deepEqual(noLog.listTopicDurableLogReadbackCaches(), []);
  assert.deepEqual(audit(noLog), []);
  noLog.close();
  // A durable log, but offload never enabled.
  const noOffload = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.throws(
    () => noOffload.setTopicDurableLogReadbackCache('t', { readbackCacheMaxSegments: 1 }),
    /requires EventBusOptions\.durableLogSegmentOffload to be set/,
  );
  assert.deepEqual(audit(noOffload), []);
  noOffload.close();
  // Bad topics refuse on a configured bus.
  const { bus } = offloadBus(mem);
  for (const badTopic of ['', 42, null]) {
    assert.throws(
      () => bus.setTopicDurableLogReadbackCache(badTopic as never, { readbackCacheMaxSegments: 1 }),
      RangeError,
    );
  }
  assert.throws(
    () => bus.setTopicDurableLogReadbackCache('t', { readbackCacheMaxSegments: 1 }, 42 as never),
    RangeError,
  );
  assert.deepEqual(audit(bus), []);
  assert.equal(bus.getTopicDurableLogReadbackCache('t'), undefined);
  bus.close();
});

test('an illegal patch leaves live overrides and audit untouched', () => {
  const mem = new CountingMemoryS3();
  const { bus } = offloadBus(mem);
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxSegments: 4 }, 'ops-lead');
  assert.equal(audit(bus).length, 1);
  for (const bad of [
    { readbackCacheMaxSegments: -1 },
    { readbackCacheMaxSegments: 1.5 },
    { readbackCacheMaxSegments: Number.NaN },
    { readbackCacheMaxSegments: '4' },
    { readbackCacheMaxBytes: -1 },
    { readbackCacheMaxBytes: 2.5 },
    { readbackCacheMaxBytes: Number.NaN },
    { readbackCacheMaxBytes: '1024' },
    null,
    [],
    'wide',
  ]) {
    assert.throws(() => bus.setTopicDurableLogReadbackCache('hot', bad as never), RangeError);
  }
  // The failed calls changed nothing: the override, the effective
  // bounds, and the audit log are exactly as before.
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.deepEqual(liveRootEffective(bus, 'hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.equal(audit(bus).length, 1);
  // A valid revision afterwards still works on the untouched state.
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxBytes: 4096 }, 'ops-lead');
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    topic: 'hot',
    readbackCacheMaxSegments: 4,
    oldReadbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4096,
    oldReadbackCacheMaxBytes: DEFAULT_BYTES,
  });
  bus.close();
});

test('a hot topic amplified past the global bound caches all of its segments', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem, { readbackCacheMaxSegments: 2 });
  const log = rootLog(bus);
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  await archiveAndOffloadTopic(dir, log, 'hot', 6);
  await archiveAndOffloadTopic(dir, log, 'hot', 11);
  await archiveAndOffloadTopic(dir, log, 'hot', 16);
  // The global bound of 2 would keep only two segments; the hot topic
  // is amplified to 4.
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxSegments: 4 }, 'ops-lead');
  assert.deepEqual(audit(bus)[0].detail, {
    topic: 'hot',
    readbackCacheMaxSegments: 4,
    oldReadbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    oldReadbackCacheMaxBytes: DEFAULT_BYTES,
  });
  pullTopic(log, 'hot');
  for (const seg of ['1-5', '6-10', '11-15', '16-20']) {
    assert.equal(mem.gets(keyFor('hot', seg)), 1);
  }
  assert.equal(log.stats().s3ReadbackCacheHits, 0);
  // A second full replay serves all four segments from the cache — the
  // hot topic really holds four, not the global two.
  pullTopic(log, 'hot');
  for (const seg of ['1-5', '6-10', '11-15', '16-20']) {
    assert.equal(mem.gets(keyFor('hot', seg)), 1);
  }
  assert.equal(log.stats().s3ReadbackCacheHits, 4);
  bus.close();
});

test('a cold topic with a zero bound never caches, while a sibling still does', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem, { readbackCacheMaxSegments: 2 });
  const log = rootLog(bus);
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  await archiveAndOffloadTopic(dir, log, 'cold', 6);
  await archiveAndOffloadTopic(dir, log, 'cold', 11);
  bus.setTopicDurableLogReadbackCache('cold', { readbackCacheMaxSegments: 0 });
  // The sibling still caches under the live global bound.
  pullTopic(log, 'hot');
  assert.equal(mem.gets(keyFor('hot', '1-5')), 1);
  assert.equal(log.stats().s3ReadbackCacheHits, 0);
  pullTopic(log, 'hot');
  assert.equal(mem.gets(keyFor('hot', '1-5')), 1);
  assert.equal(log.stats().s3ReadbackCacheHits, 1);
  // The cold topic downloads on every replay — nothing is ever retained.
  pullTopic(log, 'cold');
  assert.equal(mem.gets(keyFor('cold', '6-10')), 1);
  assert.equal(mem.gets(keyFor('cold', '11-15')), 1);
  assert.equal(log.stats().s3ReadbackCacheHits, 1);
  pullTopic(log, 'cold');
  assert.equal(mem.gets(keyFor('cold', '6-10')), 2);
  assert.equal(mem.gets(keyFor('cold', '11-15')), 2);
  assert.equal(log.stats().s3ReadbackCacheHits, 1);
  bus.close();
});

test('clearing the override falls back to the live global bounds', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem, { readbackCacheMaxSegments: 2 });
  const log = rootLog(bus);
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  await archiveAndOffloadTopic(dir, log, 'hot', 6);
  await archiveAndOffloadTopic(dir, log, 'hot', 11);
  await archiveAndOffloadTopic(dir, log, 'hot', 16);
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxSegments: 4 });
  pullTopic(log, 'hot');
  pullTopic(log, 'hot');
  assert.equal(log.stats().s3ReadbackCacheHits, 4);
  // Clearing falls back to the live global bound of 2 at once: the two
  // oldest cached segments are pruned now, not on the next insert.
  bus.setTopicDurableLogReadbackCache('hot', undefined);
  assert.equal(bus.getTopicDurableLogReadbackCache('hot'), undefined);
  assert.equal(liveRootOverride(bus, 'hot'), undefined);
  assert.deepEqual(liveRootEffective(bus, 'hot'), {
    readbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.deepEqual(audit(bus)[1].detail, {
    topic: 'hot',
    readbackCacheMaxSegments: null,
    oldReadbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: null,
    oldReadbackCacheMaxBytes: DEFAULT_BYTES,
  });
  // The surviving tail (16-20) still hits the cache.
  const tail = log.readSince('hot', 15, { includeArchived: true });
  assert.deepEqual(
    tail.map((r) => r.seq),
    [16, 17, 18, 19, 20],
  );
  assert.equal(mem.gets(keyFor('hot', '16-20')), 1);
  assert.equal(log.stats().s3ReadbackCacheHits, 5);
  // The pruned head re-downloads on a full replay.
  pullTopic(log, 'hot');
  for (const seg of ['1-5', '6-10', '11-15', '16-20']) {
    assert.equal(mem.gets(keyFor('hot', seg)), 2);
  }
  assert.equal(log.stats().s3ReadbackCacheHits, 5);
  // The topic now follows the live global bounds — move them after
  // clearing and the topic follows the new values.
  bus.setDurableLogReadbackCache({ readbackCacheMaxSegments: 4 });
  assert.deepEqual(liveRootEffective(bus, 'hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  bus.close();
});

test('tightening a topic prunes that topic’s cached segments at once', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem);
  const log = rootLog(bus);
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  await archiveAndOffloadTopic(dir, log, 'hot', 6);
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxSegments: 2 });
  pullTopic(log, 'hot');
  assert.equal(mem.gets(keyFor('hot', '1-5')), 1);
  assert.equal(mem.gets(keyFor('hot', '6-10')), 1);
  assert.equal(log.stats().s3ReadbackCacheHits, 0);
  // Tighten to one segment: the least-recently-used (1-5) is evicted
  // now, not on the next insert.
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxSegments: 1 });
  const tail = log.readSince('hot', 5, { includeArchived: true });
  assert.deepEqual(
    tail.map((r) => r.seq),
    [6, 7, 8, 9, 10],
  );
  assert.equal(mem.gets(keyFor('hot', '1-5')), 1);
  assert.equal(mem.gets(keyFor('hot', '6-10')), 1);
  assert.equal(log.stats().s3ReadbackCacheHits, 1);
  // The evicted head re-downloads on a full replay.
  pullTopic(log, 'hot');
  assert.equal(mem.gets(keyFor('hot', '1-5')), 2);
  assert.equal(mem.gets(keyFor('hot', '6-10')), 2);
  assert.equal(log.stats().s3ReadbackCacheHits, 1);
  // Tightening the byte bound to 1 empties the cache the same way, and
  // restoring it re-enables caching from the next pull.
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxBytes: 1 });
  pullTopic(log, 'hot');
  assert.equal(mem.gets(keyFor('hot', '1-5')), 3);
  assert.equal(mem.gets(keyFor('hot', '6-10')), 3);
  assert.equal(log.stats().s3ReadbackCacheHits, 1);
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxBytes: DEFAULT_BYTES });
  pullTopic(log, 'hot');
  assert.equal(mem.gets(keyFor('hot', '1-5')), 4);
  assert.equal(mem.gets(keyFor('hot', '6-10')), 4);
  const tailAgain = log.readSince('hot', 5, { includeArchived: true });
  assert.deepEqual(
    tailAgain.map((r) => r.seq),
    [6, 7, 8, 9, 10],
  );
  assert.equal(mem.gets(keyFor('hot', '6-10')), 4);
  assert.equal(log.stats().s3ReadbackCacheHits, 2);
  bus.close();
});

test('a namespace registered after the revision opens with the live mapping', () => {
  const mem = new CountingMemoryS3();
  const { bus } = offloadBus(mem);
  // A namespace registered before the revision follows the fan-out.
  bus.createNamespace('t0');
  bus.setTopicDurableLogReadbackCache('t0/hot', { readbackCacheMaxSegments: 4 });
  assert.deepEqual(liveChildOverride(bus, 't0', 't0/hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.deepEqual(liveChildEffective(bus, 't0', 't0/hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  // A namespace registered after the revision opens with the live mapping.
  bus.setTopicDurableLogReadbackCache('t1/hot', { readbackCacheMaxSegments: 4 });
  bus.createNamespace('t1');
  assert.deepEqual(liveChildOverride(bus, 't1', 't1/hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.deepEqual(liveChildEffective(bus, 't1', 't1/hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  // Uncovered topics on the child still follow the live global bounds.
  assert.deepEqual(liveChildEffective(bus, 't1', 't1/other'), {
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  bus.close();
});

test('a later global revision does NOT clear a per-topic override (EB-612/613/614 pinning rule)', async () => {
  // DIVERGENCE from EB-615, pinned here: a per-topic entry/age/dedup/
  // retain/key-compaction/readback-cache override pins the topic against
  // later global moves, but a per-topic segment-rotation override does
  // NOT (a full `setDurableLogSegmentRotation` clears every per-topic
  // rotation override, the EB-591 per-namespace precedent: the global
  // move resets divergence). The global readback-cache revision
  // therefore moves only the topics without an override, and never
  // clears a per-topic readback-cache override.
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem);
  const log = rootLog(bus);
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  await archiveAndOffloadTopic(dir, log, 'hot', 6);
  await archiveAndOffloadTopic(dir, log, 'hot', 11);
  await archiveAndOffloadTopic(dir, log, 'hot', 16);
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxSegments: 4 });
  pullTopic(log, 'hot');
  pullTopic(log, 'hot');
  assert.equal(log.stats().s3ReadbackCacheHits, 4);
  // The global move tightens every uncovered topic — but the pinned hot
  // topic keeps its override, and its cached segments survive the
  // global prune (they are within the override's bounds).
  bus.setDurableLogReadbackCache({
    readbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: 1024 * 1024,
  });
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.deepEqual(liveRootEffective(bus, 'hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.deepEqual(liveRootEffective(bus, 'other'), {
    readbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: 1024 * 1024,
  });
  pullTopic(log, 'hot');
  for (const seg of ['1-5', '6-10', '11-15', '16-20']) {
    assert.equal(mem.gets(keyFor('hot', seg)), 1);
  }
  assert.equal(log.stats().s3ReadbackCacheHits, 8);
  // The global revision itself is audited under its own action.
  assert.equal(
    bus.getSubscriptionAudit({ action: 'durable_log_readback_cache_revised' }).length,
    1,
  );
  bus.close();
});

test('get/list round-trip; re-affirming an override and clearing a bare topic are no-ops with no audit', () => {
  const mem = new CountingMemoryS3();
  const { bus } = offloadBus(mem);
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxSegments: 4 }, 'ops');
  bus.setTopicDurableLogReadbackCache('cold', { readbackCacheMaxSegments: 0 }, 'ops');
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('cold'), {
    readbackCacheMaxSegments: 0,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.equal(bus.getTopicDurableLogReadbackCache('other'), undefined);
  assert.deepEqual(bus.listTopicDurableLogReadbackCaches(), [
    {
      topic: 'hot',
      limits: { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: DEFAULT_BYTES },
    },
    {
      topic: 'cold',
      limits: { readbackCacheMaxSegments: 0, readbackCacheMaxBytes: DEFAULT_BYTES },
    },
  ]);
  // Re-affirming the current override is a no-op: no retune, no audit —
  // whether the patch carries one field or both.
  bus.setTopicDurableLogReadbackCache('hot', { readbackCacheMaxSegments: 4 }, 'ops');
  bus.setTopicDurableLogReadbackCache('hot', {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  }, 'ops');
  // A patch with neither field is a no-op too.
  bus.setTopicDurableLogReadbackCache('hot', {}, 'ops');
  // Clearing a topic that holds no override is a no-op too.
  bus.setTopicDurableLogReadbackCache('other', undefined, 'ops');
  assert.equal(audit(bus).length, 2);
  // Installing the live global bounds as an override still counts: it
  // pins the topic against later global moves (along EB-614).
  bus.setTopicDurableLogReadbackCache('events', {
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  }, 'ops');
  assert.equal(audit(bus).length, 3);
  assert.deepEqual(audit(bus)[2].detail, {
    topic: 'events',
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    oldReadbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    oldReadbackCacheMaxBytes: DEFAULT_BYTES,
  });
  bus.setDurableLogReadbackCache({ readbackCacheMaxSegments: 2 });
  assert.deepEqual(liveRootEffective(bus, 'events'), {
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.deepEqual(liveRootEffective(bus, 'hot'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  bus.close();
});
