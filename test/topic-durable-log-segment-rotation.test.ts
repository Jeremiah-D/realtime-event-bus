/**
 * Per-topic durable-log segment-rotation triggers live revision (EB-615).
 *
 * `setTopicDurableLogSegmentRotation(topic, patch, actor?)` installs one
 * concrete topic's own rotation triggers — when that topic's live segment
 * closes and archives — without moving any sibling topic or the live
 * global triggers. `undefined` as the patch clears the override and the
 * topic falls back to the live global triggers. A partial revision moves
 * only the fields provided (passing a field as `undefined` clears that
 * trigger, as long as at least one remains). Tightening never forces an
 * immediate rotation (the next append past the tightened budget closes
 * the segment); loosening governs from the next append. The revision
 * fans out to the root log and every namespace child log, and a namespace
 * registered later opens with the live bus mapping; inside a namespace
 * child log the topic override wins over the namespace's own triggers
 * (EB-591). On a bus with no rotation configured the revision enables
 * rotation with the topic's triggers as the new bus-global triggers
 * (EB-566). A bus without `durableLogDir` refuses fail-closed; illegal
 * values fail closed with the live overrides and the audit log untouched;
 * an identical revision, or a patch with neither field, is a no-op with
 * no audit. Audited as `topic_durable_log_segment_rotation_revised`
 * (topic and from/to triggers, `null` when a trigger is unset — the first
 * revision of a topic reports the live global triggers as its previous
 * triggers, since that is what the topic was following). The revision is
 * live-only — a restart clears every per-topic override.
 *
 * DIVERGENCE from EB-612/613/614, pinned by the tests below: a per-topic
 * entry/age/dedup/retain override pins the topic against later global
 * moves, but a per-topic rotation override does NOT — a full
 * `setDurableLogSegmentRotation` clears every per-topic rotation override
 * (the EB-591 per-namespace precedent: the global move resets
 * divergence), so a topic reverts to the new bus triggers until it is
 * revised again topic by topic.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog, type SegmentRotationOptions } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-topic-seg-rot-'));

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'topic_durable_log_segment_rotation_revised' });

/** Reopens a log directory and reads back one topic's live records. */
const readBack = (dir: string, topic: string) =>
  DurableTopicLog.open({ dir }).readSince(topic, 0);

/** The live per-topic override on the root log itself. */
const liveRootOverride = (bus: EventBus, topic: string) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.topicSegmentRotation(topic);

/** The triggers in force for one topic on the root log itself. */
const liveRootEffective = (bus: EventBus, topic: string) =>
  (bus as unknown as { durableLog: DurableTopicLog })
    .durableLog.currentTopicSegmentRotation(topic);

/** The bus's live global rotation triggers — read off the root log itself. */
const liveGlobal = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.currentSegmentRotation();

/** The live rotation triggers of one namespace's child log. */
const liveChildRotation = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .currentSegmentRotation();

/** The live per-topic override on one namespace's child log. */
const liveChildOverride = (bus: EventBus, prefix: string, topic: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .topicSegmentRotation(topic);

/** The triggers in force for one topic on one namespace's child log. */
const liveChildEffective = (bus: EventBus, prefix: string, topic: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .currentTopicSegmentRotation(topic);

const childDir = (dir: string, prefix: string) =>
  join(dir, 'namespaces', encodeURIComponent(prefix));

/** Publishes `n` numbered payloads to each of the given topics. */
function publishMany(bus: EventBus, topics: string[], n: number, tag: string): void {
  for (let i = 0; i < n; i += 1) {
    for (const topic of topics) bus.publish(topic, `${tag}-${i}`);
  }
}

test('DurableTopicLog.setTopicSegmentRotation stores, returns the previous override, and clears', () => {
  const log = DurableTopicLog.open({
    dir: freshDir(),
    segmentRotation: { maxEntriesPerSegment: 5, maxSegmentAgeMs: 1000 },
  });
  assert.equal(log.topicSegmentRotation('t'), undefined);
  assert.equal(
    log.setTopicSegmentRotation('t', { maxEntriesPerSegment: 2 }),
    undefined,
  );
  assert.deepEqual(log.topicSegmentRotation('t'), { maxEntriesPerSegment: 2 });
  assert.deepEqual(log.currentTopicSegmentRotation('t'), { maxEntriesPerSegment: 2 });
  assert.deepEqual(log.currentTopicSegmentRotation('other'), {
    maxEntriesPerSegment: 5,
    maxSegmentAgeMs: 1000,
  });
  // The journal stores the triggers as given — the bus merges the
  // partial patch over the triggers in force before calling here.
  assert.deepEqual(log.setTopicSegmentRotation('t', { maxSegmentAgeMs: 1000 }), {
    maxEntriesPerSegment: 2,
  });
  assert.deepEqual(log.topicSegmentRotation('t'), { maxSegmentAgeMs: 1000 });
  assert.deepEqual(log.setTopicSegmentRotation('t', undefined), { maxSegmentAgeMs: 1000 });
  assert.equal(log.topicSegmentRotation('t'), undefined);
  assert.deepEqual(log.currentTopicSegmentRotation('t'), {
    maxEntriesPerSegment: 5,
    maxSegmentAgeMs: 1000,
  });
});

test('DurableTopicLog.setTopicSegmentRotation installs rotation for one topic on an unconfigured log', () => {
  const dir = freshDir();
  const log = DurableTopicLog.open({ dir });
  for (let i = 0; i < 3; i += 1) {
    log.append({ seq: i + 1, topic: 'hot', at: 1000 + i, payload: `old-${i}` });
    log.append({ seq: i + 1, topic: 'cold', at: 1000 + i, payload: `old-${i}` });
  }
  log.setTopicSegmentRotation('hot', { maxEntriesPerSegment: 2 });
  // Seeded from disk: the 3 stored records count toward the new
  // segment, so the next append rotates; the uncovered topic keeps
  // accumulating under no rotation.
  log.append({ seq: 4, topic: 'hot', at: 2000, payload: 'new-0' });
  assert.deepEqual(
    log.readSince('hot', 0).map((r) => r.payload),
    [],
  );
  log.append({ seq: 5, topic: 'hot', at: 2001, payload: 'new-1' });
  assert.deepEqual(
    log.readSince('hot', 0).map((r) => r.payload),
    ['new-1'],
  );
  log.append({ seq: 4, topic: 'cold', at: 2000, payload: 'new-0' });
  assert.deepEqual(
    log.readSince('cold', 0).map((r) => r.payload),
    ['old-0', 'old-1', 'old-2', 'new-0'],
  );
  // Clearing the override stops the topic rotating again (no global).
  log.setTopicSegmentRotation('hot', undefined);
  log.append({ seq: 6, topic: 'hot', at: 2002, payload: 'new-2' });
  assert.deepEqual(
    log.readSince('hot', 0).map((r) => r.payload),
    ['new-1', 'new-2'],
  );
});

test('setTopicDurableLogSegmentRotation requires durableLogDir and a valid actor', () => {
  const noLog = new EventBus();
  assert.throws(
    () => noLog.setTopicDurableLogSegmentRotation('t', { maxEntriesPerSegment: 2 }),
    /requires EventBusOptions\.durableLogDir to be set/,
  );
  assert.throws(
    () => noLog.setTopicDurableLogSegmentRotation('t', { maxEntriesPerSegment: 2 }, ''),
    /actor must be a non-empty string/,
  );
  // The getters stay inert without a log: no override installed.
  assert.equal(noLog.getTopicDurableLogSegmentRotation('t'), undefined);
  assert.deepEqual(noLog.listTopicDurableLogSegmentRotations(), []);
  assert.deepEqual(audit(noLog), []);
  noLog.close();

  const bus = new EventBus({ durableLogDir: freshDir() });
  assert.throws(
    () => bus.setTopicDurableLogSegmentRotation('t', { maxEntriesPerSegment: 2 }, '' as never),
    RangeError,
  );
  assert.throws(
    () => bus.setTopicDurableLogSegmentRotation('t', { maxEntriesPerSegment: 2 }, 42 as never),
    RangeError,
  );
  assert.equal(audit(bus).length, 0);
  bus.close();
});

test('revision rejects illegal topics, patches, and triggers and leaves live state and audit untouched', () => {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  for (const badTopic of ['', 42, null]) {
    assert.throws(
      () => bus.setTopicDurableLogSegmentRotation(badTopic as never, { maxEntriesPerSegment: 2 }),
      RangeError,
    );
  }
  for (const badPatch of [null, 'x', [], 42]) {
    assert.throws(
      () => bus.setTopicDurableLogSegmentRotation('audit', badPatch as never),
      RangeError,
    );
  }
  for (const bad of [
    { maxEntriesPerSegment: 0 },
    { maxEntriesPerSegment: -1 },
    { maxEntriesPerSegment: 1.5 },
    { maxEntriesPerSegment: Number.NaN },
    { maxEntriesPerSegment: '3' },
    { maxSegmentAgeMs: 0 },
    { maxSegmentAgeMs: -1 },
    { maxSegmentAgeMs: Number.NaN },
    { maxSegmentAgeMs: Infinity },
  ]) {
    assert.throws(
      () => bus.setTopicDurableLogSegmentRotation('audit', bad as never),
      RangeError,
    );
  }
  // Clearing the only trigger is illegal too: the merged triggers must
  // still hold at least one.
  assert.throws(
    () => bus.setTopicDurableLogSegmentRotation('audit', { maxEntriesPerSegment: undefined }),
    /needs at least one of maxEntriesPerSegment \/ maxSegmentAgeMs/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(bus.getTopicDurableLogSegmentRotation('audit'), undefined);
  assert.deepEqual(bus.listTopicDurableLogSegmentRotations(), []);
  assert.equal(liveRootOverride(bus, 'audit'), undefined);
  assert.deepEqual(liveGlobal(bus), { maxEntriesPerSegment: 5 });
  // A valid revision afterwards still works on the untouched state.
  bus.setTopicDurableLogSegmentRotation('audit', { maxEntriesPerSegment: 2 }, 'ops');
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('audit'), { maxEntriesPerSegment: 2 });
  assert.equal(audit(bus)[0].actor, 'ops');
  bus.close();
});

test('hot topic cuts small segments first; the cold topic keeps its large segments', () => {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 100 },
  });
  publishMany(bus, ['hot', 'cold'], 3, 'old');
  bus.setTopicDurableLogSegmentRotation('hot', { maxEntriesPerSegment: 3 });
  // No immediate rotation: the three persisted records are still live.
  assert.deepEqual(
    readBack(dir, 'hot').map((r) => r.payload),
    ['old-0', 'old-1', 'old-2'],
  );
  // The next append trips the tightened budget (4 >= 3) and closes the
  // hot segment — the cold topic keeps growing under the global 100.
  bus.publish('hot', 'new-0');
  assert.deepEqual(readBack(dir, 'hot').map((r) => r.payload), []);
  bus.publish('cold', 'new-0');
  assert.deepEqual(
    readBack(dir, 'cold').map((r) => r.payload),
    ['old-0', 'old-1', 'old-2', 'new-0'],
  );
  bus.publish('hot', 'new-1');
  assert.deepEqual(
    readBack(dir, 'hot').map((r) => r.payload),
    ['new-1'],
  );
  assert.deepEqual(liveRootOverride(bus, 'hot'), { maxEntriesPerSegment: 3 });
  assert.deepEqual(liveRootEffective(bus, 'cold'), { maxEntriesPerSegment: 100 });
  assert.deepEqual(liveGlobal(bus), { maxEntriesPerSegment: 100 });
  bus.close();
});

test('maxSegmentAgeMs is judged on record timestamps: the overridden topic rotates early', () => {
  const dir = freshDir();
  const clock = { nowMs: 1000, now: () => clock.nowMs };
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxSegmentAgeMs: 5000 },
    now: clock.now,
  });
  bus.publish('hot', 'a'); // segment starts at t=1000.
  bus.publish('cold', 'x'); // the cold segment starts at t=1000 too.
  bus.setTopicDurableLogSegmentRotation('hot', { maxSegmentAgeMs: 2000 });
  // At t=2500 the hot segment is only 1500ms old — no rotation yet.
  clock.nowMs = 2500;
  bus.publish('hot', 'b');
  assert.deepEqual(
    readBack(dir, 'hot').map((r) => r.payload),
    ['a', 'b'],
  );
  // At t=4000 the hot segment is 3000ms old — past the revised 2000ms
  // age — while the cold segment is still inside the global 5000ms.
  clock.nowMs = 4000;
  bus.publish('hot', 'c');
  assert.deepEqual(readBack(dir, 'hot').map((r) => r.payload), []);
  bus.publish('cold', 'y');
  assert.deepEqual(
    readBack(dir, 'cold').map((r) => r.payload),
    ['x', 'y'],
  );
  bus.publish('hot', 'd');
  assert.deepEqual(
    readBack(dir, 'hot').map((r) => r.payload),
    ['d'],
  );
  bus.close();
});

test('undefined clears the override and the topic falls back to the live global triggers', () => {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  bus.setTopicDurableLogSegmentRotation('audit', { maxEntriesPerSegment: 2 });
  bus.setTopicDurableLogSegmentRotation('audit', undefined, 'ops');
  assert.equal(bus.getTopicDurableLogSegmentRotation('audit'), undefined);
  assert.deepEqual(bus.listTopicDurableLogSegmentRotations(), []);
  assert.equal(liveRootOverride(bus, 'audit'), undefined);
  assert.deepEqual(liveRootEffective(bus, 'audit'), { maxEntriesPerSegment: 5 });
  assert.deepEqual(audit(bus)[1].detail, {
    topic: 'audit',
    from: { maxEntriesPerSegment: 2, maxSegmentAgeMs: null },
    to: { maxEntriesPerSegment: 5, maxSegmentAgeMs: null },
  });
  // The topic now follows the live global triggers — move them after
  // clearing and the topic follows the new value, not the one in force
  // when the override was installed.
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 3 });
  assert.deepEqual(liveRootEffective(bus, 'audit'), { maxEntriesPerSegment: 3 });
  // 8 old + 3 new appends under the global budget of 3: the 3rd, 6th
  // and 9th appends each close the live segment.
  publishMany(bus, ['audit'], 8, 'old');
  publishMany(bus, ['audit'], 3, 'new');
  assert.deepEqual(
    readBack(dir, 'audit').map((r) => r.payload),
    ['new-1', 'new-2'],
  );
  bus.close();
});

test('a full global revision clears every per-topic override (EB-591 precedent, not EB-612 pinning)', () => {
  // DIVERGENCE, pinned here: EB-612/613/614 per-topic overrides pin
  // the topic against later global moves, but a per-topic rotation
  // override does NOT — a full `setDurableLogSegmentRotation` clears
  // it, following the EB-591 per-namespace precedent ("the global move
  // resets divergence"). A topic reverts to the new bus triggers until
  // it is revised again topic by topic.
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 100 },
  });
  bus.setTopicDurableLogSegmentRotation('hot', { maxEntriesPerSegment: 2 });
  assert.deepEqual(liveRootEffective(bus, 'hot'), { maxEntriesPerSegment: 2 });
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 50 });
  // The global move dropped the override — the topic follows the new
  // global triggers now.
  assert.equal(bus.getTopicDurableLogSegmentRotation('hot'), undefined);
  assert.deepEqual(bus.listTopicDurableLogSegmentRotations(), []);
  assert.equal(liveRootOverride(bus, 'hot'), undefined);
  assert.deepEqual(liveRootEffective(bus, 'hot'), { maxEntriesPerSegment: 50 });
  assert.deepEqual(liveGlobal(bus), { maxEntriesPerSegment: 50 });
  // Behaviour: 3 appends no longer rotate the topic (3 < 50).
  publishMany(bus, ['hot'], 3, 'old');
  assert.deepEqual(
    readBack(dir, 'hot').map((r) => r.payload),
    ['old-0', 'old-1', 'old-2'],
  );
  // The per-topic audit trail is untouched by the global move — only
  // the global action was audited for it.
  assert.equal(audit(bus).length, 1);
  bus.close();
});

test('revision fans out to namespace child logs; a late namespace reads the live override', () => {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 100 },
  });
  const ns1 = bus.createNamespace('t1');
  bus.setTopicDurableLogSegmentRotation('t1/orders', { maxEntriesPerSegment: 2 });
  assert.deepEqual(liveChildOverride(bus, 't1', 't1/orders'), { maxEntriesPerSegment: 2 });
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('t1/orders'), {
    maxEntriesPerSegment: 2,
  });
  // The 2nd append closes the child segment under the override.
  for (let i = 0; i < 3; i += 1) ns1.publish('orders', `old-${i}`);
  assert.deepEqual(
    readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload),
    ['old-2'],
  );
  // The root log never held the namespaced topic.
  assert.deepEqual(readBack(dir, 't1/orders'), []);

  // A namespace registered after the override opens with the live map.
  bus.setTopicDurableLogSegmentRotation('t2/orders', { maxEntriesPerSegment: 2 });
  const ns2 = bus.createNamespace('t2');
  assert.deepEqual(liveChildOverride(bus, 't2', 't2/orders'), { maxEntriesPerSegment: 2 });
  for (let i = 0; i < 3; i += 1) ns2.publish('orders', `old2-${i}`);
  assert.deepEqual(
    readBack(childDir(dir, 't2'), 't2/orders').map((r) => r.payload),
    ['old2-2'],
  );
  bus.close();
});

test('a topic override wins over the namespace override inside that namespace', () => {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 100 },
  });
  const ns1 = bus.createNamespace('t1');
  // The namespace cuts small segments (3) for all its topics…
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 3 });
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxEntriesPerSegment: 3 });
  // …but one topic overrides back up to 50 inside the same child log.
  bus.setTopicDurableLogSegmentRotation('t1/orders', { maxEntriesPerSegment: 50 });
  assert.deepEqual(liveChildEffective(bus, 't1', 't1/orders'), { maxEntriesPerSegment: 50 });
  assert.deepEqual(liveChildEffective(bus, 't1', 't1/other'), { maxEntriesPerSegment: 3 });
  for (let i = 0; i < 5; i += 1) ns1.publish('orders', `o-${i}`);
  for (let i = 0; i < 3; i += 1) ns1.publish('other', `x-${i}`);
  // The overridden topic kept all 5 records live (5 < 50); the sibling
  // topic rotated on its 3rd append under the namespace triggers.
  assert.deepEqual(
    readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload),
    ['o-0', 'o-1', 'o-2', 'o-3', 'o-4'],
  );
  assert.deepEqual(readBack(childDir(dir, 't1'), 't1/other').map((r) => r.payload), []);
  bus.close();
});

test('a revision identical to the current override, or an empty patch, is a no-op with no audit', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 100 },
  });
  // Installing the live global triggers as an override counts as a
  // change (it records the topic's explicit triggers).
  bus.setTopicDurableLogSegmentRotation('hot', { maxEntriesPerSegment: 100 });
  assert.equal(audit(bus).length, 1);
  // Re-affirming the same override is a no-op.
  bus.setTopicDurableLogSegmentRotation('hot', { maxEntriesPerSegment: 100 });
  assert.equal(audit(bus).length, 1);
  // A patch with neither field is a no-op.
  bus.setTopicDurableLogSegmentRotation('hot', {});
  assert.equal(audit(bus).length, 1);
  // Clearing a topic that holds no override is a no-op.
  bus.setTopicDurableLogSegmentRotation('cold', undefined);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(bus.listTopicDurableLogSegmentRotations(), [
    { topic: 'hot', triggers: { maxEntriesPerSegment: 100 } },
  ]);
  bus.close();
});

test('revision audits from/to with null for unset triggers; the first previous is the live global value', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 100, maxSegmentAgeMs: 5000 },
  });
  bus.setTopicDurableLogSegmentRotation('audit', { maxEntriesPerSegment: 2 }, 'ops-lead');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-lead');
  assert.deepEqual(audit(bus)[0].detail, {
    topic: 'audit',
    from: { maxEntriesPerSegment: 100, maxSegmentAgeMs: 5000 },
    to: { maxEntriesPerSegment: 2, maxSegmentAgeMs: 5000 },
  });
  bus.setTopicDurableLogSegmentRotation('audit', { maxSegmentAgeMs: undefined });
  assert.deepEqual(audit(bus)[1].detail, {
    topic: 'audit',
    from: { maxEntriesPerSegment: 2, maxSegmentAgeMs: 5000 },
    to: { maxEntriesPerSegment: 2, maxSegmentAgeMs: null },
  });
  bus.setTopicDurableLogSegmentRotation('audit', undefined);
  assert.deepEqual(audit(bus)[2].detail, {
    topic: 'audit',
    from: { maxEntriesPerSegment: 2, maxSegmentAgeMs: null },
    to: { maxEntriesPerSegment: 100, maxSegmentAgeMs: 5000 },
  });
  // The global triggers never moved.
  assert.deepEqual(liveGlobal(bus), { maxEntriesPerSegment: 100, maxSegmentAgeMs: 5000 });
  bus.close();
});

test('a per-topic revision on a bus without rotation enables it with the topic triggers', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  // 3 records already on disk for each topic before the revision.
  publishMany(bus, ['hot', 'cold'], 3, 'old');
  bus.setTopicDurableLogSegmentRotation('hot', { maxEntriesPerSegment: 2 }, 'ops');
  // The revision enabled rotation bus-wide with the topic's triggers
  // (the EB-566 enable) and stored the topic's override on top.
  assert.deepEqual(liveGlobal(bus), { maxEntriesPerSegment: 2 });
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('hot'), { maxEntriesPerSegment: 2 });
  assert.deepEqual(liveRootEffective(bus, 'cold'), { maxEntriesPerSegment: 2 });
  assert.deepEqual(audit(bus)[0].detail, {
    topic: 'hot',
    from: { maxEntriesPerSegment: null, maxSegmentAgeMs: null },
    to: { maxEntriesPerSegment: 2, maxSegmentAgeMs: null },
  });
  // Seeded from disk: the stored 3 records count toward the new
  // segment, so the next append rotates the hot topic — and the cold
  // topic, which follows the newly installed global triggers, too.
  bus.publish('hot', 'new-0');
  assert.deepEqual(readBack(dir, 'hot').map((r) => r.payload), []);
  bus.publish('cold', 'new-0');
  assert.deepEqual(readBack(dir, 'cold').map((r) => r.payload), []);
  bus.close();
});

test('getter and list mirror live state', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 100 },
  });
  bus.setTopicDurableLogSegmentRotation('a', { maxEntriesPerSegment: 2 });
  bus.setTopicDurableLogSegmentRotation('b', { maxSegmentAgeMs: 1000 });
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('a'), { maxEntriesPerSegment: 2 });
  // A partial patch merges over the triggers in force: `b` keeps the
  // global entry budget and only moves the age trigger.
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('b'), {
    maxEntriesPerSegment: 100,
    maxSegmentAgeMs: 1000,
  });
  assert.equal(bus.getTopicDurableLogSegmentRotation('c'), undefined);
  assert.deepEqual(bus.listTopicDurableLogSegmentRotations(), [
    { topic: 'a', triggers: { maxEntriesPerSegment: 2 } },
    { topic: 'b', triggers: { maxEntriesPerSegment: 100, maxSegmentAgeMs: 1000 } },
  ]);
  // The returned objects are fresh copies: mutating them moves nothing.
  const rows = bus.listTopicDurableLogSegmentRotations();
  rows[0].triggers.maxEntriesPerSegment = 1;
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('a'), { maxEntriesPerSegment: 2 });
  const got = bus.getTopicDurableLogSegmentRotation('a')!;
  got.maxEntriesPerSegment = 1;
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('a'), { maxEntriesPerSegment: 2 });
  // The list agrees with the live log-level overrides.
  assert.deepEqual(liveRootOverride(bus, 'a'), { maxEntriesPerSegment: 2 });
  assert.deepEqual(liveRootOverride(bus, 'b'), {
    maxEntriesPerSegment: 100,
    maxSegmentAgeMs: 1000,
  });
  bus.setTopicDurableLogSegmentRotation('a', undefined);
  assert.deepEqual(bus.listTopicDurableLogSegmentRotations(), [
    { topic: 'b', triggers: { maxEntriesPerSegment: 100, maxSegmentAgeMs: 1000 } },
  ]);
  bus.setTopicDurableLogSegmentRotation('b', undefined);
  assert.deepEqual(bus.listTopicDurableLogSegmentRotations(), []);
  bus.close();
});

test('restart clears per-topic overrides', () => {
  const dir = freshDir();
  const first = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  first.setTopicDurableLogSegmentRotation('audit', { maxEntriesPerSegment: 2 });
  publishMany(first, ['audit'], 3, 'old');
  // The 2nd append closed the segment under the override; the 3rd
  // record is the only live one.
  assert.deepEqual(
    readBack(dir, 'audit').map((r) => r.payload),
    ['old-2'],
  );
  first.close();

  const second = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  // The override did not survive the restart.
  assert.equal(second.getTopicDurableLogSegmentRotation('audit'), undefined);
  assert.deepEqual(second.listTopicDurableLogSegmentRotations(), []);
  assert.equal(liveRootOverride(second, 'audit'), undefined);
  // New appends follow the restored global bound of 5: 3 more records
  // join the live one without tripping it.
  publishMany(second, ['audit'], 3, 'new');
  assert.deepEqual(
    readBack(dir, 'audit').map((r) => r.payload),
    ['old-2', 'new-0', 'new-1', 'new-2'],
  );
  second.close();
});
