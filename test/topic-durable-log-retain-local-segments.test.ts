/**
 * Per-topic durable-log S3 offload local-retain segment count live revision (EB-613).
 *
 * `setTopicDurableLogRetainLocalSegments(topic, retainLocalSegments, actor?)`
 * installs one concrete topic's own local-retain segment count — how many
 * newest archived segments of that topic stay local after upload — without
 * moving any sibling topic or the live global count. `undefined` clears the
 * override and the topic falls back to the live global value. Tightening
 * trims the topic's local segments to the new bound at once
 * (least-recently-used first, only segments the remote manifest confirms
 * as uploaded); loosening governs from the next offload pass. A count of 0
 * keeps nothing local; `Infinity` restores full retention. An overridden
 * topic no longer follows later `setDurableLogRetainLocalSegments` moves
 * (the override pins it) until cleared. The revision fans out to the root
 * log and every namespace child log with offload installed, and a namespace
 * registered later opens with the live bus mapping. A bus without
 * `durableLogDir`, or constructed without `durableLogSegmentOffload`,
 * refuses fail-closed; illegal values and a bad actor fail closed with the
 * live overrides and the audit log untouched; an identical revision is a
 * no-op with no audit. Audited as
 * `topic_durable_log_retain_local_segments_revised` (topic and old/new
 * counts, `Infinity` recorded as `null` — the first revision of a topic
 * reports the live global value as its previous count, since that is what
 * the topic was following). The revision is live-only — a restart clears
 * every per-topic override.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DurableTopicLog } from '../src/durablelog.ts';
import { EventBus } from '../src/bus.ts';
import type { RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-topic-retain-local-seg-'));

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

/**
 * Opens a log with two offloaded segments per topic (`hot`: 1-5, 11-15;
 * `cold`: 6-10, 16-20) at the given global retain count.
 */
async function twoTopicLog(
  s3: RemoteSegmentS3Client,
  retainLocalSegments: number,
): Promise<{ dir: string; log: DurableTopicLog }> {
  const dir = freshDir();
  const log = DurableTopicLog.open({
    dir,
    segmentRotation: { maxEntriesPerSegment: 5 },
    segmentOffload: { s3, retainLocalSegments },
  });
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  await archiveAndOffloadTopic(dir, log, 'cold', 6);
  await archiveAndOffloadTopic(dir, log, 'hot', 11);
  await archiveAndOffloadTopic(dir, log, 'cold', 16);
  return { dir, log };
}

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'topic_durable_log_retain_local_segments_revised' });

/** The bus's live global retain count — read off the root log itself. */
const liveRetain = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.currentRetainLocalSegments();

/** The bus's root log, for seeding archived segments directly. */
const rootLog = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog;

/** A bus with S3 offload enabled on its durable log. */
function offloadBus(
  mem: CountingMemoryS3,
  extra: { retainLocalSegments?: number } = {},
): { bus: EventBus; dir: string } {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3: mem, ...extra },
  });
  return { bus, dir };
}

test('DurableTopicLog.setTopicRetainLocalSegments validates, returns the previous override, and leaves it untouched on illegal values', () => {
  const mem = new CountingMemoryS3();
  const log = DurableTopicLog.open({
    dir: freshDir(),
    segmentRotation: { maxEntriesPerSegment: 5 },
    segmentOffload: { s3: mem, retainLocalSegments: 2 },
  });
  assert.equal(log.topicRetainLocal('t'), undefined);
  assert.equal(log.setTopicRetainLocalSegments('t', 1), undefined);
  assert.equal(log.topicRetainLocal('t'), 1);
  assert.equal(log.setTopicRetainLocalSegments('t', 0), 1);
  assert.equal(log.setTopicRetainLocalSegments('t', undefined), 0);
  assert.equal(log.topicRetainLocal('t'), undefined);
  for (const bad of [-1, 1.5, Number.NaN, '2', -Infinity, null, undefined, {}]) {
    // `undefined` clears; everything else outside the gate refuses.
    if (bad === undefined) continue;
    assert.throws(() => log.setTopicRetainLocalSegments('t', bad as never), RangeError);
  }
  // The failed calls changed nothing.
  assert.equal(log.topicRetainLocal('t'), undefined);
  assert.equal(log.currentRetainLocalSegments(), 2);
});

test('DurableTopicLog.setTopicRetainLocalSegments refuses a log without offload', () => {
  const log = DurableTopicLog.open({
    dir: freshDir(),
    segmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.equal(log.currentRetainLocalSegments(), undefined);
  assert.throws(
    () => log.setTopicRetainLocalSegments('t', 1),
    /requires segmentOffload to be enabled/,
  );
  assert.equal(log.topicRetainLocal('t'), undefined);
});

test('tightening one topic trims it at once and the offload pass keeps trimming under the override', async () => {
  const mem = new CountingMemoryS3();
  const { dir, log } = await twoTopicLog(mem, Infinity);
  for (const [topic, seg] of [
    ['hot', '1-5'],
    ['hot', '11-15'],
    ['cold', '6-10'],
    ['cold', '16-20'],
  ] as const) {
    assert.equal(hasSegment(dir, topic, seg), true);
  }
  // Tighten only `hot`: its oldest segment is deleted at once; `cold`
  // keeps both of its segments under the global Infinity.
  log.setTopicRetainLocalSegments('hot', 1);
  assert.equal(hasSegment(dir, 'hot', '1-5'), false);
  assert.equal(hasSegment(dir, 'hot', '11-15'), true);
  assert.equal(hasSegment(dir, 'cold', '6-10'), true);
  assert.equal(hasSegment(dir, 'cold', '16-20'), true);
  // The next offload pass keeps trimming `hot` under its override while
  // `cold` still follows the global value.
  await archiveAndOffloadTopic(dir, log, 'hot', 21);
  assert.equal(hasSegment(dir, 'hot', '11-15'), false);
  assert.equal(hasSegment(dir, 'hot', '21-25'), true);
  assert.equal(hasSegment(dir, 'cold', '6-10'), true);
  assert.equal(hasSegment(dir, 'cold', '16-20'), true);
});

test('setTopicDurableLogRetainLocalSegments: tightening trims the target topic at once; siblings and the global count are untouched', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem);
  const log = rootLog(bus);
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  await archiveAndOffloadTopic(dir, log, 'cold', 6);
  await archiveAndOffloadTopic(dir, log, 'hot', 11);
  await archiveAndOffloadTopic(dir, log, 'cold', 16);
  assert.equal(liveRetain(bus), Infinity);
  bus.setTopicDurableLogRetainLocalSegments('hot', 1, 'ops-lead');
  assert.equal(hasSegment(dir, 'hot', '1-5'), false);
  assert.equal(hasSegment(dir, 'hot', '11-15'), true);
  assert.equal(hasSegment(dir, 'cold', '6-10'), true);
  assert.equal(hasSegment(dir, 'cold', '16-20'), true);
  // The global count never moved.
  assert.equal(liveRetain(bus), Infinity);
  assert.equal(bus.getStats().durableLog.retainLocalSegments, Infinity);
  const events = audit(bus);
  assert.equal(events.length, 1);
  assert.equal(events[0].actor, 'ops-lead');
  assert.deepEqual(events[0].detail, {
    topic: 'hot',
    retainLocalSegments: 1,
    oldRetainLocalSegments: null,
  });
  bus.close();
});

test('setTopicDurableLogRetainLocalSegments: loosening retains more from the next offload pass', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem, { retainLocalSegments: 1 });
  const log = rootLog(bus);
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  await archiveAndOffloadTopic(dir, log, 'cold', 6);
  await archiveAndOffloadTopic(dir, log, 'hot', 11);
  await archiveAndOffloadTopic(dir, log, 'cold', 16);
  // The global bound of 1 already trimmed each topic's older segment.
  assert.equal(hasSegment(dir, 'hot', '1-5'), false);
  assert.equal(hasSegment(dir, 'hot', '11-15'), true);
  assert.equal(hasSegment(dir, 'cold', '6-10'), false);
  assert.equal(hasSegment(dir, 'cold', '16-20'), true);
  // Loosen only `hot`: nothing is restored, but the next pass keeps two.
  bus.setTopicDurableLogRetainLocalSegments('hot', 2);
  await archiveAndOffloadTopic(dir, log, 'hot', 21);
  assert.equal(hasSegment(dir, 'hot', '11-15'), true);
  assert.equal(hasSegment(dir, 'hot', '21-25'), true);
  // `cold` still follows the global bound of 1.
  assert.equal(hasSegment(dir, 'cold', '16-20'), true);
  assert.equal(liveRetain(bus), 1);
  bus.close();
});

test('setTopicDurableLogRetainLocalSegments: clearing falls back to the live global value', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem, { retainLocalSegments: 1 });
  const log = rootLog(bus);
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  await archiveAndOffloadTopic(dir, log, 'cold', 6);
  await archiveAndOffloadTopic(dir, log, 'hot', 11);
  await archiveAndOffloadTopic(dir, log, 'cold', 16);
  // Pin `hot` to 0: its remaining local segment is deleted at once.
  bus.setTopicDurableLogRetainLocalSegments('hot', 0);
  assert.equal(hasSegment(dir, 'hot', '11-15'), false);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('hot'), 0);
  // Clearing falls back to the global bound of 1 from the next pass.
  bus.setTopicDurableLogRetainLocalSegments('hot', undefined);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('hot'), undefined);
  await archiveAndOffloadTopic(dir, log, 'hot', 21);
  assert.equal(hasSegment(dir, 'hot', '21-25'), true);
  assert.deepEqual(audit(bus)[1].detail, {
    topic: 'hot',
    retainLocalSegments: null,
    oldRetainLocalSegments: 0,
  });
  bus.close();
});

test('setTopicDurableLogRetainLocalSegments: no-offload, illegal values, bad topics, and a bad actor are rejected with no audit', () => {
  const mem = new CountingMemoryS3();
  // No durable log at all.
  const noLog = new EventBus({});
  assert.throws(
    () => noLog.setTopicDurableLogRetainLocalSegments('hot', 1),
    /requires EventBusOptions\.durableLogDir to be set/,
  );
  assert.deepEqual(audit(noLog), []);
  noLog.close();
  // A durable log, but offload never enabled.
  const noOffload = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.throws(
    () => noOffload.setTopicDurableLogRetainLocalSegments('hot', 1),
    /requires EventBusOptions\.durableLogSegmentOffload to be set/,
  );
  assert.deepEqual(audit(noOffload), []);
  noOffload.close();
  // Offload installed: illegal values, bad topics, and a bad actor.
  const { bus } = offloadBus(mem, { retainLocalSegments: 2 });
  for (const bad of [-1, 1.5, Number.NaN, '2', -Infinity, null, {}]) {
    assert.throws(
      () => bus.setTopicDurableLogRetainLocalSegments('hot', bad as never),
      RangeError,
    );
  }
  for (const badTopic of ['', 42, null]) {
    assert.throws(
      () => bus.setTopicDurableLogRetainLocalSegments(badTopic as never, 1),
      RangeError,
    );
  }
  assert.throws(
    () => bus.setTopicDurableLogRetainLocalSegments('hot', 1, ''),
    /actor must be a non-empty string/,
  );
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('hot'), undefined);
  assert.deepEqual(bus.listTopicDurableLogRetainLocalSegments(), []);
  assert.equal(liveRetain(bus), 2);
  assert.deepEqual(audit(bus), []);
  bus.close();
});

test('setTopicDurableLogRetainLocalSegments: same-value revision and clearing a topic without an override are no-ops with no audit', () => {
  const mem = new CountingMemoryS3();
  const { bus } = offloadBus(mem, { retainLocalSegments: 1 });
  // Installing the live global value as an override counts as a change
  // (it pins the topic against later global moves).
  bus.setTopicDurableLogRetainLocalSegments('hot', 1);
  assert.equal(audit(bus).length, 1);
  // Re-affirming the same override is a no-op.
  bus.setTopicDurableLogRetainLocalSegments('hot', 1);
  assert.equal(audit(bus).length, 1);
  // Clearing a topic that holds no override is a no-op.
  bus.setTopicDurableLogRetainLocalSegments('cold', undefined);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(bus.listTopicDurableLogRetainLocalSegments(), [
    { topic: 'hot', retainLocalSegments: 1 },
  ]);
  bus.close();
});

test('getTopicDurableLogRetainLocalSegments / listTopicDurableLogRetainLocalSegments round-trip, with null for Infinity', () => {
  const mem = new CountingMemoryS3();
  const { bus } = offloadBus(mem);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('hot'), undefined);
  assert.deepEqual(bus.listTopicDurableLogRetainLocalSegments(), []);
  bus.setTopicDurableLogRetainLocalSegments('hot', 1);
  bus.setTopicDurableLogRetainLocalSegments('cold', 0);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('hot'), 1);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('cold'), 0);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('unknown'), undefined);
  assert.deepEqual(bus.listTopicDurableLogRetainLocalSegments(), [
    { topic: 'hot', retainLocalSegments: 1 },
    { topic: 'cold', retainLocalSegments: 0 },
  ]);
  // Revising `cold` back to Infinity records null for the new value.
  bus.setTopicDurableLogRetainLocalSegments('cold', Infinity);
  assert.deepEqual(audit(bus)[2].detail, {
    topic: 'cold',
    retainLocalSegments: null,
    oldRetainLocalSegments: 0,
  });
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('cold'), Infinity);
  // Clearing drops the topic from the list; the returned rows are fresh
  // objects, so mutating them cannot move a live override.
  bus.setTopicDurableLogRetainLocalSegments('hot', undefined);
  const rows = bus.listTopicDurableLogRetainLocalSegments();
  assert.deepEqual(rows, [{ topic: 'cold', retainLocalSegments: Infinity }]);
  rows[0].retainLocalSegments = 99;
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('cold'), Infinity);
  bus.close();
});

test('a later global revision does not move an overridden topic (the override pins it)', async () => {
  const mem = new CountingMemoryS3();
  const { bus, dir } = offloadBus(mem);
  const log = rootLog(bus);
  await archiveAndOffloadTopic(dir, log, 'hot', 1);
  await archiveAndOffloadTopic(dir, log, 'cold', 6);
  await archiveAndOffloadTopic(dir, log, 'hot', 11);
  await archiveAndOffloadTopic(dir, log, 'cold', 16);
  bus.setTopicDurableLogRetainLocalSegments('hot', 1);
  assert.equal(hasSegment(dir, 'hot', '1-5'), false);
  // Tighten the global bound to 0: `cold` loses everything local, but
  // `hot` keeps its newest segment under its override.
  bus.setDurableLogRetainLocalSegments(0);
  assert.equal(hasSegment(dir, 'hot', '11-15'), true);
  assert.equal(hasSegment(dir, 'cold', '6-10'), false);
  assert.equal(hasSegment(dir, 'cold', '16-20'), false);
  assert.equal(liveRetain(bus), 0);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('hot'), 1);
  bus.close();
});
