/**
 * Per-topic durable-log entry-count retention bound live revision (EB-614).
 *
 * `setTopicDurableLogMaxEntriesPerTopic(topic, maxEntriesPerTopic, actor?)`
 * installs one concrete topic's own retained-entry bound — how many newest
 * entries of that topic survive its next append-triggered compact — without
 * moving any sibling topic or the live global bound. `undefined` clears the
 * override and the topic falls back to the live global value. An overridden
 * topic no longer follows later `setDurableLogMaxEntriesPerTopic` moves
 * (the override pins it) until cleared. Tightening never forces an
 * immediate compact (the next append past twice the new bound rewrites the
 * file down to the newest entries under it, the same amortized 2x trigger
 * as the global bound); loosening governs from the next compact. The
 * revision fans out to the root log and every namespace child log, and a
 * namespace registered later opens with the live bus mapping. A bus without
 * `durableLogDir` refuses fail-closed; illegal values fail closed with the
 * live overrides and the audit log untouched; an identical revision is a
 * no-op with no audit. Audited as
 * `topic_durable_log_max_entries_per_topic_revised` (topic and old/new
 * bounds, `null` when cleared — the first revision of a topic reports the
 * live global bound as its previous bound, since that is what the topic was
 * following). The revision is live-only — a restart clears every per-topic
 * override.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-topic-max-entries-'));

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'topic_durable_log_max_entries_per_topic_revised' });

/** Reopens a log directory and reads back one topic's persisted records. */
const readBack = (dir: string, topic: string) =>
  DurableTopicLog.open({ dir }).readSince(topic, 0);

/** The live per-topic override on the root log itself. */
const liveRootOverride = (bus: EventBus, topic: string) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.topicMaxEntries(topic);

/** The live per-topic override on one namespace's child log. */
const liveChildOverride = (bus: EventBus, prefix: string, topic: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .topicMaxEntries(topic);

/** The bus's live global entry bound — read off the root log itself. */
const liveGlobal = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.currentMaxEntriesPerTopic();

const childDir = (dir: string, prefix: string) =>
  join(dir, 'namespaces', encodeURIComponent(prefix));

/** Publishes `n` numbered payloads to each of the given topics. */
function publishMany(bus: EventBus, topics: string[], n: number, tag: string): void {
  for (let i = 0; i < n; i += 1) {
    for (const topic of topics) bus.publish(topic, `${tag}-${i}`);
  }
}

test('DurableTopicLog.setTopicMaxEntriesPerTopic validates, returns the previous override, and leaves it untouched on illegal values', () => {
  const log = DurableTopicLog.open({ dir: freshDir(), maxEntriesPerTopic: 5 });
  assert.equal(log.topicMaxEntries('t'), undefined);
  assert.equal(log.setTopicMaxEntriesPerTopic('t', 2), undefined);
  assert.equal(log.topicMaxEntries('t'), 2);
  assert.equal(log.setTopicMaxEntriesPerTopic('t', 3), 2);
  assert.equal(log.setTopicMaxEntriesPerTopic('t', undefined), 3);
  assert.equal(log.topicMaxEntries('t'), undefined);
  for (const bad of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, '2', null, {}]) {
    assert.throws(() => log.setTopicMaxEntriesPerTopic('t', bad as never), RangeError);
  }
  // The failed calls changed nothing.
  assert.equal(log.topicMaxEntries('t'), undefined);
  assert.equal(log.currentMaxEntriesPerTopic(), 5);
});

test('DurableTopicLog.setTopicMaxEntriesPerTopic trims only that topic at its next compact', () => {
  const dir = freshDir();
  const log = DurableTopicLog.open({ dir, maxEntriesPerTopic: 5 });
  // 8 appends each: under the global bound of 5 neither topic has
  // compacted yet (8 <= 2 * 5).
  for (let i = 0; i < 8; i += 1) {
    log.append({ seq: i + 1, topic: 'audit', at: 1000 + i, payload: `old-${i}` });
    log.append({ seq: i + 1, topic: 'telemetry', at: 1000 + i, payload: `old-${i}` });
  }
  log.setTopicMaxEntriesPerTopic('audit', 2);
  // 7 more appends each. `audit` compacts under its bound of 2
  // (5 > 2 * 2 trips the trigger three times, landing on the newest 2);
  // `telemetry` compacts once under the global 5 and keeps 9.
  for (let i = 0; i < 7; i += 1) {
    log.append({ seq: 9 + i, topic: 'audit', at: 2000 + i, payload: `new-${i}` });
    log.append({ seq: 9 + i, topic: 'telemetry', at: 2000 + i, payload: `new-${i}` });
  }
  assert.deepEqual(
    log.readSince('audit', 0).map((r) => r.payload),
    ['new-5', 'new-6'],
  );
  assert.deepEqual(
    log.readSince('telemetry', 0).map((r) => r.payload),
    ['old-6', 'old-7', 'new-0', 'new-1', 'new-2', 'new-3', 'new-4', 'new-5', 'new-6'],
  );
  assert.equal(log.currentMaxEntriesPerTopic(), 5);
});

test('setTopicDurableLogMaxEntriesPerTopic requires durableLogDir and a valid actor', () => {
  const noLog = new EventBus();
  assert.throws(
    () => noLog.setTopicDurableLogMaxEntriesPerTopic('t', 2),
    /requires EventBusOptions\.durableLogDir to be set/,
  );
  assert.throws(
    () => noLog.setTopicDurableLogMaxEntriesPerTopic('t', 2, ''),
    /actor must be a non-empty string/,
  );
  // The getters stay inert without a log: no override installed.
  assert.equal(noLog.getTopicDurableLogMaxEntriesPerTopic('t'), undefined);
  assert.deepEqual(noLog.listTopicDurableLogMaxEntriesPerTopic(), []);
  assert.deepEqual(audit(noLog), []);
  noLog.close();

  const bus = new EventBus({ durableLogDir: freshDir() });
  assert.throws(
    () => bus.setTopicDurableLogMaxEntriesPerTopic('t', 2, '' as never),
    RangeError,
  );
  assert.throws(
    () => bus.setTopicDurableLogMaxEntriesPerTopic('t', 2, 42 as never),
    RangeError,
  );
  assert.equal(audit(bus).length, 0);
  bus.close();
});

test('revision rejects illegal topics and values and leaves live state and audit untouched', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxEntriesPerTopic: 5 });
  for (const badTopic of ['', 42, null]) {
    assert.throws(
      () => bus.setTopicDurableLogMaxEntriesPerTopic(badTopic as never, 2),
      RangeError,
    );
  }
  for (const bad of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, '2', null, {}]) {
    assert.throws(
      () => bus.setTopicDurableLogMaxEntriesPerTopic('audit', bad as never),
      RangeError,
    );
  }
  assert.equal(audit(bus).length, 0);
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('audit'), undefined);
  assert.deepEqual(bus.listTopicDurableLogMaxEntriesPerTopic(), []);
  assert.equal(liveRootOverride(bus, 'audit'), undefined);
  assert.equal(liveGlobal(bus), 5);
  // A valid revision afterwards still works on the untouched state.
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', 2, 'ops');
  assert.equal(audit(bus).length, 1);
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('audit'), 2);
  assert.equal(audit(bus)[0].actor, 'ops');
  bus.close();
});

test('tightening affects only that topic; the uncovered topic keeps the global bound', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxEntriesPerTopic: 5 });
  publishMany(bus, ['audit', 'telemetry'], 8, 'old');
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', 2);
  publishMany(bus, ['audit', 'telemetry'], 7, 'new');
  // `audit` compacted under its bound of 2 down to the newest 2;
  // `telemetry` compacted once under the global 5 and keeps 9.
  assert.deepEqual(
    readBack(dir, 'audit').map((r) => r.payload),
    ['new-5', 'new-6'],
  );
  assert.deepEqual(
    readBack(dir, 'telemetry').map((r) => r.payload),
    ['old-6', 'old-7', 'new-0', 'new-1', 'new-2', 'new-3', 'new-4', 'new-5', 'new-6'],
  );
  assert.equal(liveGlobal(bus), 5);
  bus.close();
});

test('loosening affects only that topic; the uncovered topic keeps the tight global bound', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxEntriesPerTopic: 5 });
  publishMany(bus, ['audit', 'telemetry'], 8, 'old');
  // The audit topic is loosened far past the tight global bound.
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', 50);
  publishMany(bus, ['audit', 'telemetry'], 7, 'new');
  // 15 appends never trip `audit`'s bound of 50 (15 <= 2 * 50), so all
  // 15 survive; `telemetry` compacts once under the global 5.
  assert.deepEqual(
    readBack(dir, 'audit').map((r) => r.payload),
    [
      'old-0', 'old-1', 'old-2', 'old-3', 'old-4', 'old-5', 'old-6', 'old-7',
      'new-0', 'new-1', 'new-2', 'new-3', 'new-4', 'new-5', 'new-6',
    ],
  );
  assert.deepEqual(
    readBack(dir, 'telemetry').map((r) => r.payload),
    ['old-6', 'old-7', 'new-0', 'new-1', 'new-2', 'new-3', 'new-4', 'new-5', 'new-6'],
  );
  assert.equal(liveGlobal(bus), 5);
  bus.close();
});

test('undefined clears the override and the topic falls back to the live global value', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxEntriesPerTopic: 5 });
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', 2);
  // Move the global bound after installing the override, then clear:
  // the topic must follow the *live* global value, not the one in
  // force when the override was installed.
  bus.setDurableLogMaxEntriesPerTopic(3);
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', undefined, 'ops');
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('audit'), undefined);
  assert.deepEqual(bus.listTopicDurableLogMaxEntriesPerTopic(), []);
  assert.equal(liveRootOverride(bus, 'audit'), undefined);
  assert.deepEqual(audit(bus)[1].detail, {
    topic: 'audit',
    maxEntriesPerTopic: null,
    oldMaxEntriesPerTopic: 2,
  });
  // Under the live global bound of 3, 8 + 3 appends compact to the
  // newest 3.
  publishMany(bus, ['audit'], 8, 'old');
  publishMany(bus, ['audit'], 3, 'new');
  assert.deepEqual(
    readBack(dir, 'audit').map((r) => r.payload),
    ['new-0', 'new-1', 'new-2'],
  );
  bus.close();
});

test('a covered topic ignores later global revisions while an uncovered topic follows them', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxEntriesPerTopic: 5 });
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', 2);
  bus.setDurableLogMaxEntriesPerTopic(3);
  // The override pins the topic: the global move left it at 2.
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('audit'), 2);
  assert.equal(liveRootOverride(bus, 'audit'), 2);
  assert.equal(liveGlobal(bus), 3);
  publishMany(bus, ['audit', 'telemetry'], 8, 'old');
  publishMany(bus, ['audit', 'telemetry'], 7, 'new');
  // The override was installed before the old publishes, so `audit`'s
  // 8 old appends already compacted twice under its bound of 2
  // (leaving [old-6, old-7]); the 7 new appends land on [new-4, new-5,
  // new-6]. `telemetry` followed the moved global bound of 3 down to
  // the newest 3.
  assert.deepEqual(
    readBack(dir, 'audit').map((r) => r.payload),
    ['new-4', 'new-5', 'new-6'],
  );
  assert.deepEqual(
    readBack(dir, 'telemetry').map((r) => r.payload),
    ['new-4', 'new-5', 'new-6'],
  );
  bus.close();
});

test('tightening does not force an immediate compact', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxEntriesPerTopic: 5 });
  publishMany(bus, ['audit'], 8, 'old');
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', 2);
  // No immediate compact: all 8 records are still on disk.
  assert.deepEqual(
    readBack(dir, 'audit').map((r) => r.payload),
    ['old-0', 'old-1', 'old-2', 'old-3', 'old-4', 'old-5', 'old-6', 'old-7'],
  );
  // The very next append trips the new 2x trigger and compacts.
  bus.publish('audit', 'new-0');
  assert.deepEqual(
    readBack(dir, 'audit').map((r) => r.payload),
    ['old-7', 'new-0'],
  );
  bus.close();
});

test('a revision identical to the current override is a no-op with no audit', () => {
  const bus = new EventBus({ durableLogDir: freshDir(), durableLogMaxEntriesPerTopic: 5 });
  // Installing the live global value as an override counts as a change
  // (it pins the topic against later global moves).
  bus.setTopicDurableLogMaxEntriesPerTopic('hot', 5);
  assert.equal(audit(bus).length, 1);
  // Re-affirming the same override is a no-op.
  bus.setTopicDurableLogMaxEntriesPerTopic('hot', 5);
  assert.equal(audit(bus).length, 1);
  // Clearing a topic that holds no override is a no-op.
  bus.setTopicDurableLogMaxEntriesPerTopic('cold', undefined);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(bus.listTopicDurableLogMaxEntriesPerTopic(), [
    { topic: 'hot', maxEntriesPerTopic: 5 },
  ]);
  bus.close();
});

test('revision audits previous and current, with the first previous equal to the live global value', () => {
  const bus = new EventBus({ durableLogDir: freshDir(), durableLogMaxEntriesPerTopic: 5 });
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', 2, 'ops-lead');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-lead');
  assert.deepEqual(audit(bus)[0].detail, {
    topic: 'audit',
    maxEntriesPerTopic: 2,
    oldMaxEntriesPerTopic: 5,
  });
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', 3);
  assert.deepEqual(audit(bus)[1].detail, {
    topic: 'audit',
    maxEntriesPerTopic: 3,
    oldMaxEntriesPerTopic: 2,
  });
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', undefined);
  assert.deepEqual(audit(bus)[2].detail, {
    topic: 'audit',
    maxEntriesPerTopic: null,
    oldMaxEntriesPerTopic: 3,
  });
  // The global bound never moved.
  assert.equal(liveGlobal(bus), 5);
  bus.close();
});

test('revision fans out to namespace child logs; a late namespace reads the live override', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxEntriesPerTopic: 5 });
  const ns1 = bus.createNamespace('t1');
  bus.setTopicDurableLogMaxEntriesPerTopic('t1/orders', 2);
  assert.equal(liveChildOverride(bus, 't1', 't1/orders'), 2);
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('t1/orders'), 2);
  for (let i = 0; i < 8; i += 1) ns1.publish('orders', `old-${i}`);
  for (let i = 0; i < 7; i += 1) ns1.publish('orders', `new-${i}`);
  // The override was installed before the old publishes, so the 8 old
  // appends already compacted twice under the bound of 2.
  assert.deepEqual(
    readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload),
    ['new-4', 'new-5', 'new-6'],
  );

  // A namespace registered after the override opens with the live map.
  bus.setTopicDurableLogMaxEntriesPerTopic('t2/orders', 2);
  const ns2 = bus.createNamespace('t2');
  assert.equal(liveChildOverride(bus, 't2', 't2/orders'), 2);
  for (let i = 0; i < 8; i += 1) ns2.publish('orders', `old2-${i}`);
  for (let i = 0; i < 7; i += 1) ns2.publish('orders', `new2-${i}`);
  assert.deepEqual(
    readBack(childDir(dir, 't2'), 't2/orders').map((r) => r.payload),
    ['new2-4', 'new2-5', 'new2-6'],
  );
  bus.close();
});

test('getter and list mirror live state', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.setTopicDurableLogMaxEntriesPerTopic('a', 2);
  bus.setTopicDurableLogMaxEntriesPerTopic('b', 3);
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('a'), 2);
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('b'), 3);
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('c'), undefined);
  assert.deepEqual(bus.listTopicDurableLogMaxEntriesPerTopic(), [
    { topic: 'a', maxEntriesPerTopic: 2 },
    { topic: 'b', maxEntriesPerTopic: 3 },
  ]);
  // The returned rows are fresh objects: mutating them moves nothing.
  const rows = bus.listTopicDurableLogMaxEntriesPerTopic();
  rows[0].maxEntriesPerTopic = 1;
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('a'), 2);
  // The list agrees with the live log-level overrides.
  assert.equal(liveRootOverride(bus, 'a'), 2);
  assert.equal(liveRootOverride(bus, 'b'), 3);
  bus.setTopicDurableLogMaxEntriesPerTopic('a', undefined);
  assert.deepEqual(bus.listTopicDurableLogMaxEntriesPerTopic(), [
    { topic: 'b', maxEntriesPerTopic: 3 },
  ]);
  bus.setTopicDurableLogMaxEntriesPerTopic('b', undefined);
  assert.deepEqual(bus.listTopicDurableLogMaxEntriesPerTopic(), []);
  bus.close();
});

test('restart clears per-topic overrides', () => {
  const dir = freshDir();
  const first = new EventBus({ durableLogDir: dir, durableLogMaxEntriesPerTopic: 5 });
  first.setTopicDurableLogMaxEntriesPerTopic('audit', 2);
  publishMany(first, ['audit'], 8, 'old');
  first.close();

  const second = new EventBus({ durableLogDir: dir, durableLogMaxEntriesPerTopic: 5 });
  // The override did not survive the restart.
  assert.equal(second.getTopicDurableLogMaxEntriesPerTopic('audit'), undefined);
  assert.deepEqual(second.listTopicDurableLogMaxEntriesPerTopic(), []);
  assert.equal(liveRootOverride(second, 'audit'), undefined);
  // The 8 old appends had already compacted under the (then live)
  // override of 2, leaving the newest 2 on disk; new appends now
  // follow the restored global bound of 5 and never trip it.
  publishMany(second, ['audit'], 7, 'new');
  assert.deepEqual(
    readBack(dir, 'audit').map((r) => r.payload),
    ['old-6', 'old-7', 'new-0', 'new-1', 'new-2', 'new-3', 'new-4', 'new-5', 'new-6'],
  );
  second.close();
});
