/**
 * Per-topic durable-log keyed-compaction switch live revision (EB-616).
 *
 * `setTopicDurableLogKeyCompaction(topic, enabled, actor?)` installs one
 * concrete topic's own key-compaction switch — whether that topic's log
 * keeps only the latest record per key (Kafka-style) or its full history
 * — without moving any sibling topic or the live global switch.
 * `undefined` clears the override and the topic falls back to the live
 * global flag. Enabling takes effect at once: the read view switches to
 * latest-per-key immediately (and the topic's key index is rebuilt from
 * the records already on disk, so pre-existing dead weight counts toward
 * the amortized compact trigger); disabling is a view switch, not an
 * un-delete — the read view returns to full history at once. The revision
 * fans out to the root log and every namespace child log, and a namespace
 * registered later opens with the live bus mapping. A bus without
 * `durableLogDir` refuses fail-closed; illegal values fail closed with
 * the live overrides and the audit log untouched; an identical revision,
 * or clearing a topic that holds no override, is a no-op with no audit.
 * Audited as `topic_durable_log_key_compaction_revised` (topic and
 * old/new flags, `null` when cleared — the first revision of a topic
 * reports the live global flag as its previous flag, since that is what
 * the topic was following). The revision is live-only — a restart clears
 * every per-topic override. Sealed segments are never rewritten and the
 * keyed-exemption rule (`applyBytesBound`) follows the topic's own flag,
 * so a compacting topic's latest-per-key values are never evicted by the
 * byte bound.
 *
 * DIVERGENCE from EB-615, pinned by the tests below: a per-topic
 * entry/age/dedup/retain/key-compaction override pins the topic against
 * later global moves (EB-612/613/614), but a per-topic segment-rotation
 * override does NOT — a full `setDurableLogSegmentRotation` clears every
 * per-topic rotation override (the EB-591 per-namespace precedent: the
 * global move resets divergence). A global `setDurableLogKeyCompaction`
 * therefore moves only the topics without an override.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-topic-key-compact-'));

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'topic_durable_log_key_compaction_revised' });

/** Reopens a log directory and reads back one topic's persisted records. */
const readBack = (dir: string, topic: string) =>
  DurableTopicLog.open({ dir }).readSince(topic, 0);

/** The live per-topic override on the root log itself. */
const liveRootOverride = (bus: EventBus, topic: string) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.topicKeyCompaction(topic);

/** The key-compaction flag in force for one topic on the root log itself. */
const liveRootEffective = (bus: EventBus, topic: string) =>
  (bus as unknown as { durableLog: DurableTopicLog })
    .durableLog.currentTopicKeyCompaction(topic);

/** The live read view of one topic on the root log itself. */
const liveRead = (bus: EventBus, topic: string) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.readSince(topic, 0);

/** The live per-topic override on one namespace's child log. */
const liveChildOverride = (bus: EventBus, prefix: string, topic: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .topicKeyCompaction(topic);

/** The key-compaction flag in force for one topic on one namespace's child log. */
const liveChildEffective = (bus: EventBus, prefix: string, topic: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .currentTopicKeyCompaction(topic);

const childDir = (dir: string, prefix: string) =>
  join(dir, 'namespaces', encodeURIComponent(prefix));

/** Publishes `n` numbered payloads with the same key to each of the given topics. */
function publishKeyed(bus: EventBus, topics: string[], n: number, key: string, tag: string): void {
  for (let i = 0; i < n; i += 1) {
    for (const topic of topics) bus.publish(topic, `${tag}-${i}`, { key });
  }
}

test('DurableTopicLog.setTopicKeyCompaction stores, returns the previous override, and clears', () => {
  const log = DurableTopicLog.open({ dir: freshDir(), keyCompaction: false });
  assert.equal(log.topicKeyCompaction('t'), undefined);
  assert.equal(log.currentTopicKeyCompaction('t'), false);
  assert.equal(log.setTopicKeyCompaction('t', true), undefined);
  assert.equal(log.topicKeyCompaction('t'), true);
  assert.equal(log.currentTopicKeyCompaction('t'), true);
  assert.equal(log.currentTopicKeyCompaction('other'), false);
  assert.equal(log.setTopicKeyCompaction('t', false), true);
  assert.equal(log.currentTopicKeyCompaction('t'), false);
  assert.equal(log.setTopicKeyCompaction('t', undefined), false);
  assert.equal(log.topicKeyCompaction('t'), undefined);
  assert.equal(log.currentTopicKeyCompaction('t'), false);
  // A log constructed with compaction on falls back to true after clearing.
  const onLog = DurableTopicLog.open({ dir: freshDir(), keyCompaction: true });
  onLog.setTopicKeyCompaction('t', false);
  assert.equal(onLog.currentTopicKeyCompaction('t'), false);
  assert.equal(onLog.setTopicKeyCompaction('t', undefined), false);
  assert.equal(onLog.currentTopicKeyCompaction('t'), true);
});

test('snapshot topic compacts to latest-per-key while the event-stream topic keeps full history', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  publishKeyed(bus, ['snap', 'events'], 5, 'BTC', 'p');
  bus.setTopicDurableLogKeyCompaction('snap', true);
  assert.equal(liveRootOverride(bus, 'snap'), true);
  assert.equal(liveRootEffective(bus, 'snap'), true);
  assert.equal(liveRootEffective(bus, 'events'), false);
  // The read view switches at once for the snapshot topic — even before
  // the file is rewritten — while the event topic still replays everything.
  assert.deepEqual(
    liveRead(bus, 'snap').map((r) => r.payload),
    ['p-4'],
  );
  assert.deepEqual(
    liveRead(bus, 'events').map((r) => r.payload),
    ['p-0', 'p-1', 'p-2', 'p-3', 'p-4'],
  );
  // The manual compact rewrites the snapshot file to the latest value;
  // the event file is never touched.
  const { compacted } = bus.triggerDurableLogCompaction('snap');
  assert.deepEqual(compacted, ['snap']);
  assert.deepEqual(
    readBack(dir, 'snap').map((r) => r.payload),
    ['p-4'],
  );
  assert.deepEqual(
    readBack(dir, 'events').map((r) => r.payload),
    ['p-0', 'p-1', 'p-2', 'p-3', 'p-4'],
  );
  bus.close();
});

test('enabling the override rebuilds the topic key index, so pre-existing dead weight trips the amortized trigger', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxEntriesPerTopic: 4 });
  // Five same-key appends while compaction is off: the dead weight sits
  // on disk uncounted (no index is maintained while the flag is off).
  publishKeyed(bus, ['snap', 'events'], 5, 'BTC', 'p');
  bus.setTopicDurableLogKeyCompaction('snap', true);
  // One more append each: the rebuilt index counts 4 superseded records,
  // the new append makes 5 >= the bound of 4, and the amortized trigger
  // compacts the snapshot topic at once — the event topic never trips it.
  bus.publish('snap', 'p-5', { key: 'BTC' });
  bus.publish('events', 'p-5', { key: 'BTC' });
  assert.deepEqual(
    readBack(dir, 'snap').map((r) => r.payload),
    ['p-5'],
  );
  assert.deepEqual(
    readBack(dir, 'events').map((r) => r.payload),
    ['p-0', 'p-1', 'p-2', 'p-3', 'p-4', 'p-5'],
  );
  bus.close();
});

test('clearing the override falls back to the live global flag', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogKeyCompaction: true });
  publishKeyed(bus, ['snap'], 3, 'BTC', 'p');
  // The snapshot topic opts out while the bus compacts globally.
  bus.setTopicDurableLogKeyCompaction('snap', false);
  assert.equal(liveRootEffective(bus, 'snap'), false);
  assert.deepEqual(
    liveRead(bus, 'snap').map((r) => r.payload),
    ['p-0', 'p-1', 'p-2'],
  );
  assert.deepEqual(audit(bus)[0].detail, {
    topic: 'snap',
    enabled: false,
    oldEnabled: true,
  });
  // Clearing restores the live global flag at once — the read view
  // dedupes again even before the file is rewritten.
  bus.setTopicDurableLogKeyCompaction('snap', undefined);
  assert.equal(bus.getTopicDurableLogKeyCompaction('snap'), undefined);
  assert.equal(liveRootOverride(bus, 'snap'), undefined);
  assert.equal(liveRootEffective(bus, 'snap'), true);
  assert.deepEqual(
    liveRead(bus, 'snap').map((r) => r.payload),
    ['p-2'],
  );
  assert.deepEqual(audit(bus)[1].detail, {
    topic: 'snap',
    enabled: null,
    oldEnabled: false,
  });
  // The topic now follows the live global flag — move it after clearing
  // and the topic follows the new value, not the one in force when the
  // override was installed.
  bus.setDurableLogKeyCompaction(false);
  assert.equal(liveRootEffective(bus, 'snap'), false);
  bus.close();
});

test('a namespace registered after the revision opens with the live mapping', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  bus.setTopicDurableLogKeyCompaction('t1/snap', true);
  const ns1 = bus.createNamespace('t1');
  assert.equal(liveChildOverride(bus, 't1', 't1/snap'), true);
  assert.equal(liveChildEffective(bus, 't1', 't1/snap'), true);
  assert.equal(liveChildEffective(bus, 't1', 't1/events'), false);
  // Keyed records published inside the namespace collapse to
  // latest-per-key on the child log's read view, before any compact.
  for (let i = 0; i < 3; i += 1) ns1.publish('snap', `v${i}`, { key: 'K' });
  const childLog = (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get('t1')!;
  assert.deepEqual(
    childLog.readSince('t1/snap', 0).map((r) => r.payload),
    ['v2'],
  );
  // The manual namespace compact rewrites the child file to the latest value.
  bus.triggerNamespaceDurableLogCompaction('t1', 't1/snap');
  assert.deepEqual(
    readBack(childDir(dir, 't1'), 't1/snap').map((r) => r.payload),
    ['v2'],
  );
  bus.close();
});

test('revision rejects illegal values and actors and leaves live state and audit untouched', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  for (const badTopic of ['', 42, null]) {
    assert.throws(
      () => bus.setTopicDurableLogKeyCompaction(badTopic as never, true),
      RangeError,
    );
  }
  for (const bad of ['yes', 1, 0, null, {}, []]) {
    assert.throws(
      () => bus.setTopicDurableLogKeyCompaction('snap', bad as never),
      RangeError,
    );
  }
  assert.throws(
    () => bus.setTopicDurableLogKeyCompaction('snap', true, ''),
    RangeError,
  );
  assert.throws(
    () => bus.setTopicDurableLogKeyCompaction('snap', true, 42 as never),
    RangeError,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(bus.getTopicDurableLogKeyCompaction('snap'), undefined);
  assert.deepEqual(bus.listTopicDurableLogKeyCompactions(), []);
  assert.equal(liveRootOverride(bus, 'snap'), undefined);
  assert.equal(liveRootEffective(bus, 'snap'), false);
  // A valid revision afterwards still works on the untouched state.
  bus.setTopicDurableLogKeyCompaction('snap', true, 'ops');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops');
  bus.close();
});

test('setTopicDurableLogKeyCompaction requires durableLogDir and a valid actor', () => {
  const noLog = new EventBus();
  assert.throws(
    () => noLog.setTopicDurableLogKeyCompaction('t', true),
    /requires EventBusOptions\.durableLogDir to be set/,
  );
  assert.throws(
    () => noLog.setTopicDurableLogKeyCompaction('t', true, ''),
    /actor must be a non-empty string/,
  );
  // The getters stay inert without a log: no override installed.
  assert.equal(noLog.getTopicDurableLogKeyCompaction('t'), undefined);
  assert.deepEqual(noLog.listTopicDurableLogKeyCompactions(), []);
  assert.deepEqual(audit(noLog), []);
  noLog.close();

  const bus = new EventBus({ durableLogDir: freshDir() });
  assert.throws(
    () => bus.setTopicDurableLogKeyCompaction('t', true, '' as never),
    RangeError,
  );
  assert.throws(
    () => bus.setTopicDurableLogKeyCompaction('t', true, 42 as never),
    RangeError,
  );
  assert.equal(audit(bus).length, 0);
  bus.close();
});

test('a later global revision does NOT clear a per-topic override (EB-612/613/614 pinning rule)', () => {
  // DIVERGENCE from EB-615, pinned here: a per-topic entry/age/dedup/
  // retain override pins the topic against later global moves, and a
  // per-topic key-compaction override does the same — but a per-topic
  // segment-rotation override does NOT (a full
  // `setDurableLogSegmentRotation` clears every per-topic rotation
  // override, the EB-591 per-namespace precedent: the global move resets
  // divergence). The global key switch therefore moves only the topics
  // without an override.
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  publishKeyed(bus, ['snap', 'events'], 3, 'K', 'p');
  bus.setTopicDurableLogKeyCompaction('snap', true);
  bus.setDurableLogKeyCompaction(true);
  assert.equal(bus.getTopicDurableLogKeyCompaction('snap'), true);
  assert.equal(liveRootEffective(bus, 'snap'), true);
  assert.equal(liveRootEffective(bus, 'events'), true);
  bus.setDurableLogKeyCompaction(false);
  // The global move flips the uncovered topic back to full history but
  // leaves the pinned snapshot topic compacting.
  assert.equal(bus.getTopicDurableLogKeyCompaction('snap'), true);
  assert.equal(liveRootEffective(bus, 'snap'), true);
  assert.equal(liveRootEffective(bus, 'events'), false);
  assert.deepEqual(
    liveRead(bus, 'snap').map((r) => r.payload),
    ['p-2'],
  );
  assert.deepEqual(
    liveRead(bus, 'events').map((r) => r.payload),
    ['p-0', 'p-1', 'p-2'],
  );
  bus.close();
});

test('get/list round-trip; re-affirming an override and clearing a bare topic are no-ops with no audit', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  bus.setTopicDurableLogKeyCompaction('snap', true, 'ops');
  bus.setTopicDurableLogKeyCompaction('cfg', false, 'ops');
  assert.equal(bus.getTopicDurableLogKeyCompaction('snap'), true);
  assert.equal(bus.getTopicDurableLogKeyCompaction('cfg'), false);
  assert.equal(bus.getTopicDurableLogKeyCompaction('other'), undefined);
  assert.deepEqual(bus.listTopicDurableLogKeyCompactions(), [
    { topic: 'snap', enabled: true },
    { topic: 'cfg', enabled: false },
  ]);
  // Re-affirming the current override is a no-op: no retune, no audit.
  bus.setTopicDurableLogKeyCompaction('snap', true, 'ops');
  // Clearing a topic that holds no override is a no-op too.
  bus.setTopicDurableLogKeyCompaction('other', undefined, 'ops');
  assert.equal(audit(bus).length, 2);
  // Installing the live global value as an override still counts: it pins
  // the topic against later global moves (along EB-614).
  bus.setTopicDurableLogKeyCompaction('events', false, 'ops');
  assert.equal(audit(bus).length, 3);
  assert.deepEqual(audit(bus)[2].detail, {
    topic: 'events',
    enabled: false,
    oldEnabled: false,
  });
  bus.setDurableLogKeyCompaction(true);
  assert.equal(liveRootEffective(bus, 'events'), false);
  assert.equal(liveRootEffective(bus, 'snap'), true);
  bus.close();
});
