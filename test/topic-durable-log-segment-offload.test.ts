/**
 * Per-topic durable-log S3 segment offload live enable/disable (EB-618).
 *
 * `setTopicDurableLogSegmentOffload(topic, opts | null | undefined, actor?)`
 * installs one concrete topic's own S3 offload channel — its own client,
 * key prefix, local-retain count, and readback-cache bounds — without
 * moving any sibling topic or the live global offload. `null` disables
 * offload for that topic (uninstall: already-uploaded segments stay
 * remote, locally-trimmed segments are NOT restored, and later sealed
 * segments stay local); `undefined` clears the override and the topic
 * falls back to the live global value. An overridden topic no longer
 * follows later global moves (the override pins it — the EB-612/613/
 * 614/617 rule) until cleared: a later global install, a global disable
 * plus re-install, and a global key-prefix revision all leave it alone.
 * The revision fans out to the root log and every namespace child log,
 * and a namespace registered later opens with the live bus mapping. A
 * bus without `durableLogDir` refuses fail-closed; a topic without
 * segment rotation refuses (only sealed segments are offloaded); illegal
 * options reuse the construction-time gate (`resolveSegmentOffloadOptions`:
 * a usable S3 client, a non-empty key prefix, a non-negative-integer or
 * `Infinity` retain count, non-negative-integer readback-cache bounds)
 * and leave the live overrides and the audit log untouched. An identical
 * revision, disabling an already-disabled topic, or clearing a topic
 * that holds no override is a no-op with no audit. Audited as
 * `topic_durable_log_segment_offload_revised` (topic and old/new key
 * prefix, namespace, retain count, readback-cache bounds, and dry-run
 * brand — `null` when cleared or disabled, `Infinity` recorded as
 * `null`; the first revision of a topic reports the live global values
 * as its previous values, since that is what the topic was following).
 * The revision is live-only — a restart clears every per-topic override.
 *
 * DIVERGENCE from EB-615, pinned by the tests below: a per-topic
 * segment-rotation override does NOT pin — a full
 * `setDurableLogSegmentRotation` clears every per-topic rotation
 * override (the EB-591 per-namespace precedent) — but a per-topic
 * segment-offload override DOES pin, like the EB-612/613/614/617 maps:
 * `setDurableLogSegmentOffload` is install-only (it throws when
 * offload is already enabled) and never clears a per-topic override,
 * and neither does a global disable plus re-install.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DurableTopicLog } from '../src/durablelog.ts';
import { EventBus } from '../src/bus.ts';
import type { RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-topic-segment-offload-'));

const DEFAULT_BYTES = 64 * 1024 * 1024;
const DEFAULT_PREFIX = 'durable-log-offload';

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

/** Archives one segment for a topic and runs an offload pass over it. */
async function archiveAndOffloadTopic(
  dir: string,
  log: DurableTopicLog,
  topic: string,
  fromSeq: number,
): Promise<void> {
  await archiveTopicSegment(dir, log, topic, fromSeq);
  log.offloadNow();
}

/** The remote key for one archived segment. */
const keyFor = (topic: string, segId: string, prefix = DEFAULT_PREFIX, namespace = '') =>
  `${prefix}/${namespace === '' ? '' : `${encodeURIComponent(namespace)}/`}${encodeURIComponent(topic)}.seg-${segId}.jsonl.gz`;

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'topic_durable_log_segment_offload_revised' });

/** The bus's root log, for seeding archived segments directly. */
const rootLog = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog;

/** The live per-topic override on the root log itself. */
const liveRootOverride = (bus: EventBus, topic: string) =>
  rootLog(bus).topicSegmentOffload(topic);

/** The offload in force for one topic on the root log itself. */
const liveRootEffective = (bus: EventBus, topic: string) =>
  rootLog(bus).currentTopicSegmentOffload(topic);

/** The live per-topic override on one namespace's child log. */
const liveChildOverride = (bus: EventBus, prefix: string, topic: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .topicSegmentOffload(topic);

/** The offload in force for one topic on one namespace's child log. */
const liveChildEffective = (bus: EventBus, prefix: string, topic: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .currentTopicSegmentOffload(topic);

/** A bus with S3 offload enabled on its durable log. */
function offloadBus(
  mem: CountingMemoryS3,
  extra: { keyPrefix?: string; retainLocalSegments?: number } = {},
): { bus: EventBus; dir: string } {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3: mem, retainLocalSegments: 0, ...extra },
  });
  return { bus, dir };
}

/** A bus with segment rotation but no S3 offload at all. */
function rotationOnlyBus(): { bus: EventBus; dir: string } {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  return { bus, dir };
}

/** Pulls every archived segment of one topic into the readback cache (a full archived replay). */
function pullTopic(log: DurableTopicLog, topic: string) {
  return log.readSince(topic, 0, { includeArchived: true });
}

test('DurableTopicLog.setTopicSegmentOffload stores, returns the previous override, and clears', () => {
  const mem = new CountingMemoryS3();
  const log = DurableTopicLog.open({
    dir: freshDir(),
    segmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.equal(log.topicSegmentOffload('t'), undefined);
  assert.equal(log.currentTopicSegmentOffload('t'), undefined);
  // Install: returns no previous override; the override is visible and in force.
  assert.equal(
    log.setTopicSegmentOffload('t', { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 }),
    undefined,
  );
  assert.deepEqual(log.topicSegmentOffload('t'), {
    keyPrefix: 'hot-prefix',
    namespace: '',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  assert.deepEqual(log.currentTopicSegmentOffload('t'), {
    keyPrefix: 'hot-prefix',
    namespace: '',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  // Re-install: returns the previous override.
  assert.deepEqual(
    log.setTopicSegmentOffload('t', { s3: mem, keyPrefix: 'hot-v2', retainLocalSegments: 1 }),
    {
      keyPrefix: 'hot-prefix',
      namespace: '',
      retainLocalSegments: 0,
      readbackCacheMaxSegments: 16,
      readbackCacheMaxBytes: DEFAULT_BYTES,
      isDryRun: undefined,
    },
  );
  // Disable: returns the previous override; the marker is null and nothing is in force.
  assert.deepEqual(log.setTopicSegmentOffload('t', null), {
    keyPrefix: 'hot-v2',
    namespace: '',
    retainLocalSegments: 1,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  assert.equal(log.topicSegmentOffload('t'), null);
  assert.equal(log.currentTopicSegmentOffload('t'), undefined);
  // Clear: returns the null marker; the topic holds no override at all.
  assert.equal(log.setTopicSegmentOffload('t', undefined), null);
  assert.equal(log.topicSegmentOffload('t'), undefined);
  assert.equal(log.currentTopicSegmentOffload('t'), undefined);
});

test('DurableTopicLog.setTopicSegmentOffload refuses a log without rotation and illegal options', () => {
  const mem = new CountingMemoryS3();
  const noRotation = DurableTopicLog.open({ dir: freshDir() });
  assert.throws(
    () => noRotation.setTopicSegmentOffload('t', { s3: mem }),
    /segmentOffload requires segmentRotation/,
  );
  assert.equal(noRotation.topicSegmentOffload('t'), undefined);
  const log = DurableTopicLog.open({
    dir: freshDir(),
    segmentRotation: { maxEntriesPerSegment: 5 },
  });
  const badClients = [{}, { putObject: () => {} }, null, 's3', 42];
  for (const s3 of badClients) {
    assert.throws(
      () => log.setTopicSegmentOffload('t', { s3: s3 as never }),
      RangeError,
    );
  }
  for (const opts of [
    { s3: mem, keyPrefix: '' },
    { s3: mem, retainLocalSegments: -1 },
    { s3: mem, retainLocalSegments: 1.5 },
    { s3: mem, retainLocalSegments: Number.NaN },
    { s3: mem, readbackCacheMaxSegments: -1 },
    { s3: mem, readbackCacheMaxBytes: -1 },
    { s3: mem, readbackCacheMaxBytes: 1.5 },
  ]) {
    assert.throws(() => log.setTopicSegmentOffload('t', opts), RangeError);
  }
  assert.throws(() => log.setTopicSegmentOffload('t', 'opts' as never), RangeError);
  assert.throws(() => log.setTopicSegmentOffload('t', [] as never), RangeError);
  // The failed calls changed nothing.
  assert.equal(log.topicSegmentOffload('t'), undefined);
  assert.equal(log.currentSegmentOffload(), undefined);
});

test('setTopicDurableLogSegmentOffload requires durableLogDir and rotation; bad actor and empty topic refuse', () => {
  const mem = new CountingMemoryS3();
  const noDir = new EventBus({});
  assert.throws(
    () => noDir.setTopicDurableLogSegmentOffload('t', { s3: mem }),
    /requires EventBusOptions.durableLogDir/,
  );
  assert.equal(noDir.getSubscriptionAudit().length, 0);
  noDir.close();
  // A bus with a durable log but no rotation refuses the install.
  const noRotationDir = freshDir();
  const noRotation = new EventBus({ durableLogDir: noRotationDir });
  assert.throws(
    () => noRotation.setTopicDurableLogSegmentOffload('t', { s3: mem }),
    /segmentOffload requires segmentRotation/,
  );
  assert.equal(noRotation.getSubscriptionAudit().length, 0);
  noRotation.close();
  const { bus } = offloadBus(mem);
  assert.throws(() => bus.setTopicDurableLogSegmentOffload('', { s3: mem }), RangeError);
  assert.throws(
    () => bus.setTopicDurableLogSegmentOffload('t', { s3: mem }, 42 as never),
    RangeError,
  );
  assert.throws(
    () => bus.setTopicDurableLogSegmentOffload('t', { s3: mem }, ''),
    /actor must be a non-empty string/,
  );
  assert.equal(bus.getSubscriptionAudit().length, 0);
  assert.equal(bus.getTopicDurableLogSegmentOffload('t'), undefined);
  bus.close();
});

test('a topic override installs offload without any global offload; a sibling stays local', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = rotationOnlyBus();
  const log = rootLog(bus);
  await archiveTopicSegment(dir, log, 'hot', 1);
  await archiveTopicSegment(dir, log, 'cold', 6);
  bus.setTopicDurableLogSegmentOffload(
    'hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  const result = log.offloadNow();
  assert.equal(result.uploaded, 1);
  assert.deepEqual(result.keys, [keyFor('hot', '1-5', 'hot-prefix')]);
  assert.deepEqual(mem.listObjects('hot-prefix/'), [
    keyFor('hot', '1-5', 'hot-prefix'),
    'hot-prefix/manifest.json',
  ]);
  assert.deepEqual(mem.listObjects('cold'), []);
  // The hot segment trimmed locally (retain 0); the cold segment stayed local.
  assert.equal(hasSegment(dir, 'hot', '1-5'), false);
  assert.equal(hasSegment(dir, 'cold', '6-10'), true);
  assert.deepEqual(bus.getTopicDurableLogSegmentOffload('hot'), {
    keyPrefix: 'hot-prefix',
    namespace: '',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  assert.equal(bus.getTopicDurableLogSegmentOffload('cold'), undefined);
  assert.deepEqual(bus.listTopicDurableLogSegmentOffloads(), [
    {
      topic: 'hot',
      offload: {
        keyPrefix: 'hot-prefix',
        namespace: '',
        retainLocalSegments: 0,
        readbackCacheMaxSegments: 16,
        readbackCacheMaxBytes: DEFAULT_BYTES,
        isDryRun: undefined,
      },
    },
  ]);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, {
    topic: 'hot',
    keyPrefix: 'hot-prefix',
    oldKeyPrefix: null,
    namespace: '',
    oldNamespace: null,
    retainLocalSegments: 0,
    oldRetainLocalSegments: null,
    readbackCacheMaxSegments: 16,
    oldReadbackCacheMaxSegments: null,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    oldReadbackCacheMaxBytes: null,
    isDryRun: null,
    oldIsDryRun: null,
  });
  bus.close();
});

test('a hot topic uploads under its own prefix while a disabled cold topic stays local', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem);
  const log = rootLog(bus);
  // Install the overrides BEFORE sealing: the archive pass uploads a
  // sealed segment on its own tail, so a late install would find the
  // segments already remote under the global prefix.
  bus.setTopicDurableLogSegmentOffload(
    'hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  bus.setTopicDurableLogSegmentOffload('cold', null, 'ops');
  await archiveTopicSegment(dir, log, 'hot', 1);
  await archiveTopicSegment(dir, log, 'cold', 6);
  log.offloadNow();
  assert.deepEqual(mem.listObjects('hot-prefix/'), [
    keyFor('hot', '1-5', 'hot-prefix'),
    'hot-prefix/manifest.json',
  ]);
  assert.deepEqual(mem.listObjects(DEFAULT_PREFIX + '/'), []);
  assert.equal(hasSegment(dir, 'hot', '1-5'), false);
  assert.equal(hasSegment(dir, 'cold', '6-10'), true);
  // The disabled topic is listed with a null offload; its effective offload is none.
  assert.equal(bus.getTopicDurableLogSegmentOffload('cold'), null);
  assert.equal(liveRootEffective(bus, 'cold'), undefined);
  assert.deepEqual(bus.listTopicDurableLogSegmentOffloads(), [
    {
      topic: 'hot',
      offload: {
        keyPrefix: 'hot-prefix',
        namespace: '',
        retainLocalSegments: 0,
        readbackCacheMaxSegments: 16,
        readbackCacheMaxBytes: DEFAULT_BYTES,
        isDryRun: undefined,
      },
    },
    { topic: 'cold', offload: null },
  ]);
  // Sealing another cold segment still uploads nothing for it.
  await archiveTopicSegment(dir, log, 'cold', 11);
  log.offloadNow();
  assert.deepEqual(mem.listObjects(DEFAULT_PREFIX + '/'), []);
  assert.equal(hasSegment(dir, 'cold', '11-15'), true);
  bus.close();
});

test('disabling a topic keeps uploaded segments remote and replayable but never restores trimmed locals', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = rotationOnlyBus();
  const log = rootLog(bus);
  bus.setTopicDurableLogSegmentOffload(
    'hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  // Uploaded under the override prefix, then trimmed locally (retain 0).
  assert.deepEqual(mem.listObjects('hot-prefix/'), [
    keyFor('hot', '1-5', 'hot-prefix'),
    'hot-prefix/manifest.json',
  ]);
  assert.equal(hasSegment(dir, 'hot', '1-5'), false);
  // Disable: the remote objects stay, the trimmed local stays trimmed.
  bus.setTopicDurableLogSegmentOffload('hot', null, 'ops');
  assert.deepEqual(mem.listObjects('hot-prefix/'), [
    keyFor('hot', '1-5', 'hot-prefix'),
    'hot-prefix/manifest.json',
  ]);
  assert.equal(hasSegment(dir, 'hot', '1-5'), false);
  // The uploaded segment still replays from the override key space —
  // the disable preserves readback (along the EB-585 uninstall).
  const records = pullTopic(log, 'hot');
  assert.equal(records.length, 5);
  assert.equal(mem.gets(keyFor('hot', '1-5', 'hot-prefix')), 1);
  // A segment sealed after the disable stays local and never uploads.
  await archiveTopicSegment(dir, log, 'hot', 6);
  const result = log.offloadNow();
  assert.equal(result.uploaded, 0);
  assert.deepEqual(mem.listObjects('hot-prefix/'), [
    keyFor('hot', '1-5', 'hot-prefix'),
    'hot-prefix/manifest.json',
  ]);
  assert.equal(hasSegment(dir, 'hot', '6-10'), true);
  bus.close();
});

test('clearing the override falls back to the live global value', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem);
  const log = rootLog(bus);
  bus.setTopicDurableLogSegmentOffload(
    'hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  assert.deepEqual(mem.listObjects('hot-prefix/'), [
    keyFor('hot', '1-5', 'hot-prefix'),
    'hot-prefix/manifest.json',
  ]);
  bus.setTopicDurableLogSegmentOffload('hot', undefined, 'ops');
  assert.equal(bus.getTopicDurableLogSegmentOffload('hot'), undefined);
  assert.deepEqual(bus.listTopicDurableLogSegmentOffloads(), []);
  assert.equal(liveRootEffective(bus, 'hot')?.keyPrefix, DEFAULT_PREFIX);
  // The next sealed segment uploads under the global prefix.
  await archiveAndOffloadTopic(dir, log, 'hot', 6);
  assert.deepEqual(mem.listObjects(DEFAULT_PREFIX + '/'), [
    keyFor('hot', '6-10'),
    `${DEFAULT_PREFIX}/manifest.json`,
  ]);
  // The clear is audited with nulls as the new values and the override as the old ones.
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    topic: 'hot',
    keyPrefix: null,
    oldKeyPrefix: 'hot-prefix',
    namespace: null,
    oldNamespace: '',
    retainLocalSegments: null,
    oldRetainLocalSegments: 0,
    readbackCacheMaxSegments: null,
    oldReadbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: null,
    oldReadbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: null,
    oldIsDryRun: null,
  });
  bus.close();
});

test('an illegal revision leaves live overrides and the audit log untouched', () => {
  const mem = new CountingMemoryS3();
  const { bus } = offloadBus(mem);
  bus.setTopicDurableLogSegmentOffload(
    'hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  const bad = [
    { s3: {} },
    { s3: mem, keyPrefix: '' },
    { s3: mem, retainLocalSegments: -1 },
    { s3: mem, retainLocalSegments: 1.5 },
    { s3: mem, readbackCacheMaxSegments: -1 },
    { s3: mem, readbackCacheMaxBytes: -1 },
    'opts',
    [],
  ];
  for (const opts of bad) {
    assert.throws(
      () => bus.setTopicDurableLogSegmentOffload('hot', opts as never, 'ops'),
      RangeError,
    );
    assert.throws(
      () => bus.setTopicDurableLogSegmentOffload('fresh', opts as never, 'ops'),
      RangeError,
    );
  }
  // The live override, the bare topic, and the audit log are untouched.
  assert.deepEqual(bus.getTopicDurableLogSegmentOffload('hot'), {
    keyPrefix: 'hot-prefix',
    namespace: '',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  assert.equal(bus.getTopicDurableLogSegmentOffload('fresh'), undefined);
  assert.equal(audit(bus).length, 1);
  bus.close();
});

test('a namespace registered after the revision opens with the live mapping', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem);
  // A namespace registered before the revision follows the fan-out.
  bus.createNamespace('t0');
  bus.setTopicDurableLogSegmentOffload(
    't0/hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  assert.deepEqual(liveChildOverride(bus, 't0', 't0/hot'), {
    keyPrefix: 'hot-prefix',
    namespace: 't0',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  assert.deepEqual(liveChildEffective(bus, 't0', 't0/hot'), {
    keyPrefix: 'hot-prefix',
    namespace: 't0',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  // A namespace registered after the revision opens with the live mapping.
  bus.setTopicDurableLogSegmentOffload(
    't1/hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  bus.setTopicDurableLogSegmentOffload('t1/cold', null, 'ops');
  bus.createNamespace('t1');
  assert.deepEqual(liveChildOverride(bus, 't1', 't1/hot'), {
    keyPrefix: 'hot-prefix',
    namespace: 't1',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  assert.deepEqual(liveChildEffective(bus, 't1', 't1/hot'), {
    keyPrefix: 'hot-prefix',
    namespace: 't1',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  assert.equal(liveChildOverride(bus, 't1', 't1/cold'), null);
  assert.equal(liveChildEffective(bus, 't1', 't1/cold'), undefined);
  // Uncovered topics on the child still follow the live global offload.
  assert.deepEqual(liveChildEffective(bus, 't1', 't1/other'), {
    keyPrefix: DEFAULT_PREFIX,
    namespace: 't1',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  // Behavior: a segment sealed in the late namespace uploads under the
  // override prefix with the namespace suffix.
  const childDir = join(dir, 'namespaces', 't1');
  const child = (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get('t1')!;
  await archiveTopicSegment(childDir, child, 't1/hot', 1);
  child.offloadNow();
  assert.deepEqual(mem.listObjects('hot-prefix/'), [
    'hot-prefix/t1/manifest.json',
    keyFor('t1/hot', '1-5', 'hot-prefix', 't1'),
  ]);
  bus.close();
});

test('a later global install does NOT clear a per-topic override (EB-612/613/614/617 pinning rule)', async () => {
  // DIVERGENCE from EB-615, pinned here: a per-topic segment-rotation
  // override does NOT pin (a full `setDurableLogSegmentRotation`
  // clears every per-topic rotation override, the EB-591 precedent),
  // but a per-topic segment-offload override DOES — the global
  // `setDurableLogSegmentOffload` is install-only and never revises,
  // so there is no global move that resets this divergence.
  const mem = new CountingMemoryS3();
  const { bus, dir } = rotationOnlyBus();
  const log = rootLog(bus);
  bus.setTopicDurableLogSegmentOffload(
    'hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  // The global install lands after the topic override — and leaves it alone.
  bus.setDurableLogSegmentOffload(
    { s3: mem, keyPrefix: 'global-prefix', retainLocalSegments: 0 },
    'ops',
  );
  assert.deepEqual(bus.getTopicDurableLogSegmentOffload('hot'), {
    keyPrefix: 'hot-prefix',
    namespace: '',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  assert.deepEqual(liveRootEffective(bus, 'hot'), {
    keyPrefix: 'hot-prefix',
    namespace: '',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  assert.deepEqual(liveRootEffective(bus, 'other'), {
    keyPrefix: 'global-prefix',
    namespace: '',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  await archiveTopicSegment(dir, log, 'hot', 1);
  await archiveTopicSegment(dir, log, 'other', 6);
  log.offloadNow();
  assert.deepEqual(mem.listObjects('hot-prefix/'), [
    keyFor('hot', '1-5', 'hot-prefix'),
    'hot-prefix/manifest.json',
  ]);
  assert.deepEqual(mem.listObjects('global-prefix/'), [
    'global-prefix/manifest.json',
    keyFor('other', '6-10', 'global-prefix'),
  ]);
  bus.close();
});

test('a global disable plus re-install, and a global key-prefix revision, do NOT move a per-topic override', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem);
  const log = rootLog(bus);
  bus.setTopicDurableLogSegmentOffload(
    'hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  // The global disable stops the global channel — the pinned topic keeps uploading.
  bus.disableDurableLogSegmentOffload('ops');
  await archiveTopicSegment(dir, log, 'hot', 1);
  await archiveTopicSegment(dir, log, 'cold', 6);
  log.offloadNow();
  assert.deepEqual(mem.listObjects('hot-prefix/'), [
    keyFor('hot', '1-5', 'hot-prefix'),
    'hot-prefix/manifest.json',
  ]);
  assert.deepEqual(mem.listObjects(DEFAULT_PREFIX + '/'), []);
  assert.equal(bus.getTopicDurableLogSegmentOffload('hot')?.keyPrefix, 'hot-prefix');
  // A fresh global install under a new prefix still leaves the topic pinned.
  bus.setDurableLogSegmentOffload(
    { s3: mem, keyPrefix: 'global-v2', retainLocalSegments: 0 },
    'ops',
  );
  await archiveTopicSegment(dir, log, 'hot', 11);
  await archiveTopicSegment(dir, log, 'cold', 16);
  log.offloadNow();
  assert.deepEqual(mem.listObjects('hot-prefix/'), [
    keyFor('hot', '1-5', 'hot-prefix'),
    keyFor('hot', '11-15', 'hot-prefix'),
    'hot-prefix/manifest.json',
  ]);
  // The re-install also picks up the cold segment sealed while the
  // global channel was disabled — it was never uploaded, so it lands
  // under the fresh global prefix with the newer one.
  assert.deepEqual(mem.listObjects('global-v2/'), [
    keyFor('cold', '16-20', 'global-v2'),
    keyFor('cold', '6-10', 'global-v2'),
    'global-v2/manifest.json',
  ]);
  // A global key-prefix revision moves the global prefix only.
  bus.reviseDurableLogSegmentOffloadKeyPrefix('global-v3', 'ops');
  await archiveTopicSegment(dir, log, 'hot', 21);
  await archiveTopicSegment(dir, log, 'cold', 26);
  log.offloadNow();
  assert.deepEqual(
    mem.listObjects('hot-prefix/').filter((k) => k.endsWith('.jsonl.gz')),
    [keyFor('hot', '1-5', 'hot-prefix'), keyFor('hot', '11-15', 'hot-prefix'), keyFor('hot', '21-25', 'hot-prefix')],
  );
  assert.deepEqual(
    mem.listObjects('global-v3/').filter((k) => k.endsWith('.jsonl.gz')),
    [keyFor('cold', '26-30', 'global-v3')],
  );
  bus.close();
});

test('get/list round-trip; re-affirming an override, re-disabling, and clearing a bare topic are no-ops with no audit', () => {
  const mem = new CountingMemoryS3();
  const { bus } = offloadBus(mem);
  bus.setTopicDurableLogSegmentOffload(
    'hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  bus.setTopicDurableLogSegmentOffload('cold', null, 'ops');
  assert.deepEqual(bus.getTopicDurableLogSegmentOffload('hot'), {
    keyPrefix: 'hot-prefix',
    namespace: '',
    retainLocalSegments: 0,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: DEFAULT_BYTES,
    isDryRun: undefined,
  });
  assert.equal(bus.getTopicDurableLogSegmentOffload('cold'), null);
  assert.equal(bus.getTopicDurableLogSegmentOffload('other'), undefined);
  assert.deepEqual(bus.listTopicDurableLogSegmentOffloads(), [
    {
      topic: 'hot',
      offload: {
        keyPrefix: 'hot-prefix',
        namespace: '',
        retainLocalSegments: 0,
        readbackCacheMaxSegments: 16,
        readbackCacheMaxBytes: DEFAULT_BYTES,
        isDryRun: undefined,
      },
    },
    { topic: 'cold', offload: null },
  ]);
  // Re-affirming the current override is a no-op: no retune, no audit.
  bus.setTopicDurableLogSegmentOffload(
    'hot',
    { s3: mem, keyPrefix: 'hot-prefix', retainLocalSegments: 0 },
    'ops',
  );
  bus.setTopicDurableLogSegmentOffload(
    'hot',
    { s3: mem, retainLocalSegments: 0, keyPrefix: 'hot-prefix' },
    'ops',
  );
  // Re-disabling an already-disabled topic is a no-op too.
  bus.setTopicDurableLogSegmentOffload('cold', null, 'ops');
  // Clearing a topic that holds no override is a no-op too.
  bus.setTopicDurableLogSegmentOffload('other', undefined, 'ops');
  assert.equal(audit(bus).length, 2);
  // Installing the live global values as an override still counts: it
  // pins the topic against later global moves (along EB-617) — here the
  // topic's readback bounds stay at the override even after a global
  // retune moves every uncovered topic.
  bus.setTopicDurableLogSegmentOffload(
    'events',
    { s3: mem, retainLocalSegments: 0 },
    'ops',
  );
  assert.equal(audit(bus).length, 3);
  bus.setDurableLogReadbackCache({ readbackCacheMaxSegments: 2 });
  assert.equal(
    rootLog(bus).currentTopicReadbackCacheLimits('events')?.readbackCacheMaxSegments,
    16,
  );
  assert.equal(
    rootLog(bus).currentTopicReadbackCacheLimits('other')?.readbackCacheMaxSegments,
    2,
  );
  bus.close();
});
