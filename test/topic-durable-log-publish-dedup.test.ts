/**
 * Per-topic durable-log publish-dedup journal bound live revision (EB-612).
 *
 * `setTopicDurableLogPublishDedupMaxEntries(topic, maxEntries, actor?)`
 * installs one concrete topic's own publish-dedup journal bound — the
 * shared root `__publish_dedup.jsonl` journal trims that topic's claims
 * under its override from the topic's next claim-triggered compact,
 * while sibling topics keep following the live global bound. `undefined`
 * clears the override and the topic falls back to the live global value.
 * An overridden topic no longer follows later
 * `setDurableLogPublishDedupMaxEntries` moves (the override pins it);
 * uncovered topics keep following the live global value. Tightening
 * never forces an immediate compact; loosening governs from the next
 * compact. The dedup mechanism itself is untouched — claim identities
 * and their suppression semantics are unchanged — and the journal-level
 * trim is per-topic counting: each topic's claims are counted
 * separately, so a tightened topic compacts once its own claim count
 * passes twice its bound, without waiting for the global total. The
 * revision fans out to the root log and every namespace child log (the
 * child logs hold the bound as configuration; their journals stay empty
 * by design — claims journal to the root log alone), and a namespace
 * registered later opens with the live bus mapping. A bus without
 * `durableLogDir` refuses fail-closed; illegal values fail closed with
 * live state untouched; an identical revision is a no-op with no audit.
 * The revision is live-only — a restart clears every per-topic
 * override.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-topic-publish-dedup-'));

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'topic_durable_log_publish_dedup_max_entries_revised' });

/** Reopens a log directory and reads back its publish-dedup journal. */
const readJournal = (dir: string) => {
  const log = DurableTopicLog.open({ dir });
  return {
    count: log.publishDedupEntryCount(),
    claims: log.recoveredPublishDedup().map((e) => `${e.topic}:${e.messageId}`),
  };
};

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, prefix: string) =>
  join(dir, 'namespaces', encodeURIComponent(prefix));

/** The live per-topic publish-dedup override on the root log itself. */
const liveRootOverride = (bus: EventBus, topic: string) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.topicPublishDedup(topic);

/** The live per-topic publish-dedup override on one namespace's child log. */
const liveChildOverride = (bus: EventBus, prefix: string, topic: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .topicPublishDedup(topic);

/** The live global publish-dedup journal bound of the root log itself. */
const liveRootBound = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.currentPublishDedupMaxEntries();

/** Publishes `n` distinct idempotent claims, `m0` … `m{n-1}`. */
const publishClaims = (
  publish: (i: number) => unknown,
  n: number,
  from = 0,
) => {
  for (let i = from; i < from + n; i += 1) publish(i);
};

/** The journal's claims for one concrete topic, in claim order. */
const claimsOf = (journal: { claims: string[] }, topic: string) =>
  journal.claims.filter((c) => c.startsWith(`${topic}:`));

test('DurableTopicLog.setTopicPublishDedupMaxEntries validates, returns the previous override, and leaves it untouched on illegal values', () => {
  const log = DurableTopicLog.open({ dir: freshDir(), publishDedupMaxEntries: 5 });
  assert.equal(log.topicPublishDedup('t'), undefined);
  assert.equal(log.setTopicPublishDedupMaxEntries('t', 3), undefined);
  assert.equal(log.topicPublishDedup('t'), 3);
  assert.equal(log.setTopicPublishDedupMaxEntries('t', 2), 3);
  assert.equal(log.setTopicPublishDedupMaxEntries('t', undefined), 2);
  assert.equal(log.topicPublishDedup('t'), undefined);
  for (const bad of [0, -1, 1.5, Number.NaN, '3' as never, Infinity]) {
    assert.throws(() => log.setTopicPublishDedupMaxEntries('t', bad), RangeError);
  }
  // The failed calls changed nothing.
  assert.equal(log.topicPublishDedup('t'), undefined);
  assert.equal(log.currentPublishDedupMaxEntries(), 5);
});

test('the journal trims per topic at the log level once an override is installed', () => {
  const log = DurableTopicLog.open({ dir: freshDir(), publishDedupMaxEntries: 100 });
  const claim = (topic: string, i: number) =>
    log.appendPublishDedup({ topic, messageId: `m${i}`, at: 1000 + i });
  for (let i = 0; i < 8; i += 1) {
    claim('audit', i);
    claim('telemetry', i);
  }
  assert.equal(log.publishDedupEntryCount(), 16);
  // Tighten only the audit topic: no immediate rewrite.
  log.setTopicPublishDedupMaxEntries('audit', 3);
  assert.equal(log.publishDedupEntryCount(), 16);
  // The next audit claim trips the audit topic's own 2x trigger (9 > 6)
  // and compacts per topic: audit keeps its newest 3, telemetry keeps
  // all 8 under the global bound. The survivors stay in claim order —
  // the two topics' claims were appended interleaved.
  claim('audit', 8);
  assert.equal(log.publishDedupEntryCount(), 11);
  assert.deepEqual(
    log.recoveredPublishDedup().map((e) => `${e.topic}:${e.messageId}`),
    [
      'telemetry:m0',
      'telemetry:m1',
      'telemetry:m2',
      'telemetry:m3',
      'telemetry:m4',
      'telemetry:m5',
      'audit:m6',
      'telemetry:m6',
      'audit:m7',
      'telemetry:m7',
      'audit:m8',
    ],
  );
  // Clearing the override restores the global policy from the next
  // trigger: the next claim past twice the global bound compacts the
  // journal down to the newest claims across all topics.
  log.setTopicPublishDedupMaxEntries('audit', undefined);
  for (let i = 9; i < 199; i += 1) claim('audit', i);
  assert.equal(log.publishDedupEntryCount(), 100);
});

test('setTopicDurableLogPublishDedupMaxEntries requires durableLogDir and a valid actor', () => {
  const noLog = new EventBus();
  assert.throws(() => noLog.setTopicDurableLogPublishDedupMaxEntries('t', 3), RangeError);
  assert.throws(
    () => noLog.setTopicDurableLogPublishDedupMaxEntries('t', 3, ''),
    /actor must be a non-empty string/,
  );
  // The getters stay inert without a log: no override installed.
  assert.equal(noLog.getTopicDurableLogPublishDedupMaxEntries('t'), undefined);
  assert.deepEqual(noLog.listTopicDurableLogPublishDedupMaxEntries(), []);
  noLog.close();

  const bus = new EventBus({ durableLogDir: freshDir() });
  assert.throws(() => bus.setTopicDurableLogPublishDedupMaxEntries('t', 3, '' as never), RangeError);
  assert.throws(() => bus.setTopicDurableLogPublishDedupMaxEntries('t', 3, 42 as never), RangeError);
  assert.equal(audit(bus).length, 0);
  bus.close();
});

test('revision rejects illegal topics and values and leaves live state and audit untouched', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 100 });
  for (const badTopic of ['', 42, null]) {
    assert.throws(
      () => bus.setTopicDurableLogPublishDedupMaxEntries(badTopic as never, 3),
      RangeError,
    );
  }
  for (const bad of [0, -1, 1.5, Number.NaN, '3' as never, Infinity]) {
    assert.throws(() => bus.setTopicDurableLogPublishDedupMaxEntries('audit', bad), RangeError);
  }
  assert.equal(audit(bus).length, 0);
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('audit'), undefined);
  assert.deepEqual(bus.listTopicDurableLogPublishDedupMaxEntries(), []);
  assert.equal(liveRootOverride(bus, 'audit'), undefined);
  assert.equal(liveRootBound(bus), 100);
  // A valid revision afterwards still works on the untouched state.
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', 3, 'ops');
  assert.equal(audit(bus).length, 1);
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('audit'), 3);
  assert.equal(audit(bus)[0].actor, 'ops');
  bus.close();
});

test('tightening trims only that topic; the sibling keeps the global bound', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 100 });
  publishClaims((i) => bus.publishIdempotent('audit', i, { messageId: `m${i}` }), 8);
  publishClaims((i) => bus.publishIdempotent('telemetry', i, { messageId: `m${i}` }), 8);
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', 3);
  // No immediate rewrite: all sixteen persisted claims are still there.
  assert.equal(readJournal(dir).count, 16);
  // The next audit claim trips the audit topic's own 2x trigger (9 > 6).
  bus.publishIdempotent('audit', 8, { messageId: 'm8' });
  const journal = readJournal(dir);
  assert.equal(journal.count, 11);
  assert.deepEqual(claimsOf(journal, 'audit'), ['audit:m6', 'audit:m7', 'audit:m8']);
  assert.deepEqual(
    claimsOf(journal, 'telemetry'),
    [0, 1, 2, 3, 4, 5, 6, 7].map((i) => `telemetry:m${i}`),
  );
  // Suppression semantics are intact: a retry of the newest claim in
  // the tightened topic is still suppressed.
  assert.equal(bus.publishIdempotent('audit', 8, { messageId: 'm8' }).duplicate, true);
  bus.close();
});

test('loosening holds more for that topic while the sibling still compacts under the global bound', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 3 });
  publishClaims((i) => bus.publishIdempotent('audit', i, { messageId: `m${i}` }), 6);
  // The audit topic is loosened far past the tight global bound.
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', 100);
  publishClaims((i) => bus.publishIdempotent('audit', i, { messageId: `m${i}` }), 5, 6);
  // No compact under the loosened bound: all eleven audit claims survive.
  let journal = readJournal(dir);
  assert.deepEqual(claimsOf(journal, 'audit'), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10].map((i) => `audit:m${i}`));
  // The uncovered sibling still compacts under the global bound: its
  // 7th claim trips 2x (7 > 6) and the per-topic compact keeps its
  // newest 3 — while the loosened topic keeps all eleven.
  publishClaims((i) => bus.publishIdempotent('telemetry', i, { messageId: `m${i}` }), 7);
  journal = readJournal(dir);
  assert.deepEqual(claimsOf(journal, 'audit'), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10].map((i) => `audit:m${i}`));
  assert.deepEqual(claimsOf(journal, 'telemetry'), ['telemetry:m4', 'telemetry:m5', 'telemetry:m6']);
  bus.close();
});

test('undefined clears the override and the topic falls back to the live global value', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 3 });
  publishClaims((i) => bus.publishIdempotent('audit', i, { messageId: `m${i}` }), 6);
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', 100);
  // Move the global bound after installing the override, then clear:
  // the topic must follow the *live* global value, not the one in
  // force when the override was installed.
  bus.setDurableLogPublishDedupMaxEntries(5);
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', undefined, 'ops');
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('audit'), undefined);
  assert.deepEqual(bus.listTopicDurableLogPublishDedupMaxEntries(), []);
  assert.equal(liveRootOverride(bus, 'audit'), undefined);
  assert.deepEqual(audit(bus)[1].detail, {
    topic: 'audit',
    publishDedupMaxEntries: null,
    oldPublishDedupMaxEntries: 100,
  });
  // The cleared topic follows the live global bound again: the next
  // claim past twice the global bound (11 > 10) compacts the journal
  // down to the newest 5 claims across all topics.
  publishClaims((i) => bus.publishIdempotent('audit', i, { messageId: `m${i}` }), 5, 6);
  const journal = readJournal(dir);
  assert.equal(journal.count, 5);
  assert.deepEqual(claimsOf(journal, 'audit'), ['audit:m6', 'audit:m7', 'audit:m8', 'audit:m9', 'audit:m10']);
  bus.close();
});

test('a covered topic ignores later global revisions while an uncovered topic follows them', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 100 });
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', 3);
  bus.setDurableLogPublishDedupMaxEntries(1000);
  // The override pins the topic: the global move left it at 3.
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('audit'), 3);
  assert.equal(liveRootOverride(bus, 'audit'), 3);
  assert.equal(liveRootBound(bus), 1000);
  publishClaims((i) => bus.publishIdempotent('audit', i, { messageId: `m${i}` }), 8);
  publishClaims((i) => bus.publishIdempotent('telemetry', i, { messageId: `m${i}` }), 8);
  // The pinned topic already compacted once mid-sequence (its 7th claim
  // tripped its own 2x trigger), so it holds 4 claims here; three more
  // audit claims trip it again and compact it down to its newest 3.
  publishClaims((i) => bus.publishIdempotent('audit', i, { messageId: `m${i}` }), 3, 8);
  const journal = readJournal(dir);
  assert.equal(journal.count, 11);
  assert.deepEqual(claimsOf(journal, 'audit'), ['audit:m8', 'audit:m9', 'audit:m10']);
  assert.deepEqual(
    claimsOf(journal, 'telemetry'),
    [0, 1, 2, 3, 4, 5, 6, 7].map((i) => `telemetry:m${i}`),
  );
  // The global move audited its own action, not a topic event.
  assert.equal(audit(bus).length, 1);
  bus.close();
});

test('a revision identical to the current override is a no-op with no audit', () => {
  const bus = new EventBus({ durableLogDir: freshDir(), idempotencyMaxEntries: 100 });
  // Installing the live global value still counts: it pins the topic
  // against later global moves.
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', 100);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, {
    topic: 'audit',
    publishDedupMaxEntries: 100,
    oldPublishDedupMaxEntries: 100,
  });
  // Re-affirming the installed override is a no-op.
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', 100);
  assert.equal(audit(bus).length, 1);
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', undefined);
  assert.equal(audit(bus).length, 2);
  // Clearing a topic that holds no override is a no-op too.
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', undefined);
  assert.equal(audit(bus).length, 2);
  bus.close();
});

test('revision audits previous and current, with the first previous equal to the live global value', () => {
  const bus = new EventBus({ durableLogDir: freshDir(), idempotencyMaxEntries: 100 });
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', 3, 'ops');
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', 7, 'ops');
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', undefined, 'ops');
  const entries = audit(bus);
  assert.equal(entries.length, 3);
  assert.deepEqual(entries[0].detail, { topic: 'audit', publishDedupMaxEntries: 3, oldPublishDedupMaxEntries: 100 });
  assert.equal(entries[0].actor, 'ops');
  assert.deepEqual(entries[1].detail, { topic: 'audit', publishDedupMaxEntries: 7, oldPublishDedupMaxEntries: 3 });
  assert.deepEqual(entries[2].detail, { topic: 'audit', publishDedupMaxEntries: null, oldPublishDedupMaxEntries: 7 });

  // Without a custom global bound the first previous is the default.
  const defaulted = new EventBus({ durableLogDir: freshDir() });
  defaulted.setTopicDurableLogPublishDedupMaxEntries('audit', 5);
  assert.deepEqual(audit(defaulted)[0].detail, {
    topic: 'audit',
    publishDedupMaxEntries: 5,
    oldPublishDedupMaxEntries: 10000,
  });
  bus.close();
  defaulted.close();
});

test('revision fans out to namespace child logs; a late namespace reads the live override; the shared journal trims the namespaced topic', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 100 });
  const ns1 = bus.createNamespace('t1');
  const ns2 = bus.createNamespace('t2');
  bus.setTopicDurableLogPublishDedupMaxEntries('t1/orders', 3);
  assert.equal(liveChildOverride(bus, 't1', 't1/orders'), 3);
  assert.equal(liveChildOverride(bus, 't2', 't1/orders'), 3);
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('t1/orders'), 3);
  publishClaims((i) => ns1.publishIdempotent('orders', i, { messageId: `m${i}` }), 8);
  publishClaims((i) => ns2.publishIdempotent('orders', i, { messageId: `m${i}` }), 8);
  // The t1/orders topic already compacted once mid-sequence (its 7th
  // claim tripped its own 2x trigger), so it holds 4 claims here; three
  // more t1/orders claims trip it again in the shared root journal:
  // only t1/orders trims, t2/orders keeps all 8.
  publishClaims((i) => ns1.publishIdempotent('orders', i, { messageId: `m${i}` }), 3, 8);
  const journal = readJournal(dir);
  assert.equal(journal.count, 11);
  assert.deepEqual(claimsOf(journal, 't1/orders'), ['t1/orders:m8', 't1/orders:m9', 't1/orders:m10']);
  assert.deepEqual(
    claimsOf(journal, 't2/orders'),
    [0, 1, 2, 3, 4, 5, 6, 7].map((i) => `t2/orders:m${i}`),
  );
  // The namespace child journals stay empty by design: claims journal
  // to the root log alone.
  assert.deepEqual(readJournal(childDir(dir, 't1')), { count: 0, claims: [] });
  assert.deepEqual(readJournal(childDir(dir, 't2')), { count: 0, claims: [] });

  // A namespace registered after the override opens with the live map.
  bus.setTopicDurableLogPublishDedupMaxEntries('t3/orders', 3);
  bus.createNamespace('t3');
  assert.equal(liveChildOverride(bus, 't3', 't3/orders'), 3);
  bus.close();
});

test('getter and list mirror live state', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.setTopicDurableLogPublishDedupMaxEntries('a', 3);
  bus.setTopicDurableLogPublishDedupMaxEntries('b', 7);
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('a'), 3);
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('b'), 7);
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('c'), undefined);
  assert.deepEqual(bus.listTopicDurableLogPublishDedupMaxEntries(), [
    { topic: 'a', publishDedupMaxEntries: 3 },
    { topic: 'b', publishDedupMaxEntries: 7 },
  ]);
  // The returned rows are fresh objects: mutating them moves nothing.
  const rows = bus.listTopicDurableLogPublishDedupMaxEntries();
  rows[0].publishDedupMaxEntries = 1;
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('a'), 3);
  bus.setTopicDurableLogPublishDedupMaxEntries('a', undefined);
  assert.deepEqual(bus.listTopicDurableLogPublishDedupMaxEntries(), [
    { topic: 'b', publishDedupMaxEntries: 7 },
  ]);
  bus.setTopicDurableLogPublishDedupMaxEntries('b', undefined);
  assert.deepEqual(bus.listTopicDurableLogPublishDedupMaxEntries(), []);
  bus.close();
});

test('restart clears per-topic overrides', () => {
  const dir = freshDir();
  const first = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 100 });
  first.setTopicDurableLogPublishDedupMaxEntries('audit', 3);
  publishClaims((i) => first.publishIdempotent('audit', i, { messageId: `m${i}` }), 6);
  first.close();

  const second = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 100 });
  // The override did not survive the restart.
  assert.equal(second.getTopicDurableLogPublishDedupMaxEntries('audit'), undefined);
  assert.deepEqual(second.listTopicDurableLogPublishDedupMaxEntries(), []);
  assert.equal(liveRootOverride(second, 'audit'), undefined);
  // The journal now follows the global bound again: the 195 further
  // claims take the journal to 201 lines, tripping the 2x trigger and
  // compacting it down to the newest 100 claims.
  publishClaims((i) => second.publishIdempotent('audit', i, { messageId: `m${i}` }), 195, 6);
  assert.equal(readJournal(dir).count, 100);
  second.close();
});
