/**
 * Single-namespace durable-log publish-dedup journal bound live revision
 * (EB-609).
 *
 * `reviseNamespaceDurableLogPublishDedupMaxEntries(namespace, maxEntries, actor?)`
 * retunes the publish-dedup journal bound one namespace's child log
 * carries — without moving the root log or any sibling namespace. Only
 * the bound moves: the amortized 2x compact trigger keeps reading the
 * bound live, claim identities and their suppression semantics are
 * unchanged, and the claims already persisted are untouched. The
 * revision is stored as a per-namespace override, so a namespace deleted
 * and re-registered re-opens with the stored bound; a full
 * `setDurableLogPublishDedupMaxEntries` leaves every stored override in
 * place (the override pins it). The revision is a no-op with no audit
 * when it re-affirms the current override, refuses fail-closed with no
 * durable log, an unknown namespace, a namespace with no child log, or
 * an illegal value, and is audited as
 * `durable_log_namespace_publish_dedup_max_entries_revised`
 * (`{ namespace, publishDedupMaxEntries, oldPublishDedupMaxEntries }` —
 * the first revision of a namespace reports the live global value as its
 * previous bound).
 *
 * The claims themselves live in the single shared root journal — the
 * publish path journals every claim, namespaced by concrete topic, to
 * the root log alone (see the EB-66 note at the `appendPublishDedup`
 * call in `publishIdempotent`) — so a namespace child log's journal is
 * always empty and journal trimming follows the root bound; the
 * journal-level assertions below prove exactly that (a namespace
 * revision neither shrinks nor widens the shared journal), while the
 * bound-level assertions prove the revision itself.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-namespace-publish-dedup-'));

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_namespace_publish_dedup_max_entries_revised' });

/** Reopens a log directory and reads back its publish-dedup journal. */
const readJournal = (dir: string) => {
  const log = DurableTopicLog.open({ dir });
  return {
    count: log.publishDedupEntryCount(),
    // Concrete topic + messageId: the shared root journal holds every
    // namespace's claims, namespaced by topic.
    claims: log.recoveredPublishDedup().map((e) => `${e.topic}:${e.messageId}`),
  };
};

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

/** The live publish-dedup journal bound of the root log itself. */
const liveRootBound = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.currentPublishDedupMaxEntries();

/** The live publish-dedup journal bound of one namespace's child log. */
const liveChildBound = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .currentPublishDedupMaxEntries();

/** Publishes `n` distinct idempotent claims, `m0` … `m{n-1}`. */
const publishClaims = (
  publish: (i: number) => unknown,
  n: number,
  from = 0,
) => {
  for (let i = from; i < from + n; i += 1) publish(i);
};

test('tightening moves only that namespace; the sibling and the root keep the global bound', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 100 });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  publishClaims((i) => t1.publishIdempotent('pay', i, { messageId: `m${i}` }), 10);
  publishClaims((i) => t2.publishIdempotent('pay', i, { messageId: `m${i}` }), 10);
  publishClaims((i) => bus.publishIdempotent('pay', i, { messageId: `m${i}` }), 10);

  bus.reviseNamespaceDurableLogPublishDedupMaxEntries('t1', 3, 'ops-oncall');

  // Only the target child log moves.
  assert.equal(liveChildBound(bus, 't1'), 3);
  assert.equal(liveChildBound(bus, 't2'), 100);
  assert.equal(liveRootBound(bus), 100);
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    namespace: 't1',
    publishDedupMaxEntries: 3,
    oldPublishDedupMaxEntries: 100,
  });

  // The shared root journal is untouched by the namespace revision:
  // it still follows the root bound (100), so all 33 claims survive —
  // the tightened namespace bound did not shrink it — while the
  // target's own child journal stays empty by design (claims journal
  // to the root log alone).
  t1.publishIdempotent('pay', 10, { messageId: 'm10' });
  t2.publishIdempotent('pay', 10, { messageId: 'm10' });
  bus.publishIdempotent('pay', 10, { messageId: 'm10' });
  const rootJournal = readJournal(dir);
  assert.equal(rootJournal.count, 33);
  assert.ok(rootJournal.claims.includes('t1/pay:m10'));
  assert.ok(rootJournal.claims.includes('t2/pay:m10'));
  assert.ok(rootJournal.claims.includes('pay:m10'));
  assert.deepEqual(readJournal(childDir(dir, 't1')), { count: 0, claims: [] });
  assert.deepEqual(readJournal(childDir(dir, 't2')), { count: 0, claims: [] });
  // Suppression semantics are intact: a retry of the newest claim in
  // the tightened namespace is still suppressed.
  assert.equal(t1.publishIdempotent('pay', 10, { messageId: 'm10' }).duplicate, true);
  bus.close();
});

test('loosening widens only that namespace bound while the shared journal still follows the root bound', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 3 });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  publishClaims((i) => t1.publishIdempotent('pay', i, { messageId: `m${i}` }), 10);
  publishClaims((i) => t2.publishIdempotent('pay', i, { messageId: `m${i}` }), 10);
  // The shared root journal compacted under the tight root bound (3):
  // the 7th claim tripped 2x (7 > 6) repeatedly, leaving the newest 4.
  assert.deepEqual(readJournal(dir), {
    count: 4,
    claims: ['t2/pay:m6', 't2/pay:m7', 't2/pay:m8', 't2/pay:m9'],
  });

  // The target namespace is loosened far past the tight global bound.
  bus.reviseNamespaceDurableLogPublishDedupMaxEntries('t1', 100);
  assert.equal(liveChildBound(bus, 't1'), 100);
  assert.equal(liveChildBound(bus, 't2'), 3);
  assert.equal(liveRootBound(bus), 3);
  publishClaims((i) => t1.publishIdempotent('pay', i, { messageId: `m${i}` }), 5, 10);
  // The loosened namespace bound did not widen the shared journal: it
  // still compacted per the root bound (3) — the 12th claim tripped 2x
  // (7 > 6) down to the newest 3, leaving the newest 5 claims.
  assert.deepEqual(readJournal(dir), {
    count: 5,
    claims: ['t1/pay:m10', 't1/pay:m11', 't1/pay:m12', 't1/pay:m13', 't1/pay:m14'],
  });
  assert.deepEqual(readJournal(childDir(dir, 't1')), { count: 0, claims: [] });
  bus.close();
});

test('revision refuses without a durable log, for an unknown namespace, and for a namespace with no child log', () => {
  const noLog = new EventBus({});
  assert.throws(
    () => noLog.reviseNamespaceDurableLogPublishDedupMaxEntries('t1', 3),
    /requires EventBusOptions\.durableLogDir to be set/,
  );

  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  assert.throws(
    () => bus.reviseNamespaceDurableLogPublishDedupMaxEntries('nope', 3),
    /unknown namespace "nope"/,
  );

  // A namespace registered before the durable log was enabled has no
  // child log — its topics fell back to the root log.
  const early = new EventBus({});
  early.createNamespace('early');
  early.setDurableLog(freshDir());
  assert.throws(
    () => early.reviseNamespaceDurableLogPublishDedupMaxEntries('early', 3),
    /was registered before the durable log was enabled and has no child log/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(early).length, 0);
  noLog.close();
  bus.close();
  early.close();
});

test('revision rejects illegal values and actors and leaves live state and audit untouched', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, idempotencyMaxEntries: 42 });
  bus.createNamespace('t1');
  for (const bad of [0, -1, 1.5, Number.NaN, '100', Infinity]) {
    assert.throws(
      () => bus.reviseNamespaceDurableLogPublishDedupMaxEntries('t1', bad as never),
      /publishDedupMaxEntries must be a positive integer/,
    );
  }
  assert.throws(
    () => bus.reviseNamespaceDurableLogPublishDedupMaxEntries('t1', 3, ''),
    /actor must be a non-empty string/,
  );
  assert.throws(
    () => bus.reviseNamespaceDurableLogPublishDedupMaxEntries('t1', 3, 42 as never),
    RangeError,
  );
  assert.throws(
    () => bus.reviseNamespaceDurableLogPublishDedupMaxEntries('', 3),
    RangeError,
  );
  assert.equal(liveChildBound(bus, 't1'), 42);
  assert.equal(audit(bus).length, 0);
  bus.close();
});

test('re-affirming the current override is a no-op; installing the live global value pins the namespace', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  bus.reviseNamespaceDurableLogPublishDedupMaxEntries('t1', 3, 'ops');
  assert.equal(audit(bus).length, 1);
  // Re-affirming the override: no retune, no audit.
  bus.reviseNamespaceDurableLogPublishDedupMaxEntries('t1', 3, 'ops');
  assert.equal(audit(bus).length, 1);
  // Installing the live global value still counts: it pins the
  // namespace against later global moves.
  bus.reviseNamespaceDurableLogPublishDedupMaxEntries('t2', 10_000, 'ops');
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    namespace: 't2',
    publishDedupMaxEntries: 10_000,
    oldPublishDedupMaxEntries: 10_000,
  });
  bus.setDurableLogPublishDedupMaxEntries(7);
  assert.equal(liveChildBound(bus, 't1'), 3);
  assert.equal(liveChildBound(bus, 't2'), 10_000);
  assert.equal(liveRootBound(bus), 7);
  // The global move audited its own action, not a namespace event.
  assert.equal(audit(bus).length, 2);
  bus.close();
});

test('a deleted and re-registered namespace re-opens with its stored override', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  bus.createNamespace('cold');
  bus.reviseNamespaceDurableLogPublishDedupMaxEntries('cold', 3);
  assert.equal(liveChildBound(bus, 'cold'), 3);
  bus.deleteNamespace('cold');
  bus.createNamespace('cold');
  // The stored override survived the delete: the child log re-opens
  // with 3, not the bus-global 10000.
  assert.equal(liveChildBound(bus, 'cold'), 3);
  assert.equal(liveRootBound(bus), 10_000);
  bus.close();
});

test('an overridden namespace ignores later global revisions while an uncovered namespace follows them', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  bus.reviseNamespaceDurableLogPublishDedupMaxEntries('t1', 3);
  bus.setDurableLogPublishDedupMaxEntries(7);
  // The override pins the namespace: the global move left it at 3.
  assert.equal(liveChildBound(bus, 't1'), 3);
  // The uncovered sibling and the root followed the global move.
  assert.equal(liveChildBound(bus, 't2'), 7);
  assert.equal(liveRootBound(bus), 7);
  // The global move audited its own action, not a namespace event.
  assert.equal(audit(bus).length, 1);
  bus.close();
});
