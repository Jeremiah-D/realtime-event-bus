/**
 * Single-namespace durable-log max-age live revision (EB-606).
 *
 * `reviseNamespaceDurableLogMaxAgeMs(namespace, maxAgeMs, actor?)`
 * retunes one namespace's durable-log time-based retention bound live
 * — records older than `now - maxAgeMs` (bus clock) are evicted at
 * that namespace's child log's next compact — without moving the root
 * log or any sibling namespace. `undefined` clears the override and
 * the namespace falls back to the live bus-global value. An overridden
 * namespace no longer follows later `setDurableLogMaxAgeMs` moves (the
 * override pins it); uncovered namespaces keep following the live
 * global value. The revision is stored as a per-namespace override, so
 * a namespace deleted and re-registered re-opens with the stored bound.
 * Tightening never forces an immediate compact; loosening governs from
 * the next compact. The revision is a no-op with no audit when it
 * re-affirms the current override (including clearing a namespace that
 * holds no override), refuses fail-closed with no durable log, an
 * unknown namespace, a namespace with no child log, or an illegal
 * value, and is audited as `durable_log_namespace_max_age_revised`
 * (`{ namespace, previous, current }` — `null` when a bound is unset).
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-namespace-max-age-'));

/** A manually-advanced clock handed to the bus / log. */
function controllableClock(startMs = 1_000) {
  const clock = { nowMs: startMs, now: () => clock.nowMs };
  return clock;
}

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_namespace_max_age_revised' });

/** Reopens a log directory and reads back one topic's persisted records. */
const readBack = (dir: string, topic: string) =>
  DurableTopicLog.open({ dir }).readSince(topic, 0);

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

/** The live age bound of the root log itself. */
const liveRootMaxAge = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.currentMaxAgeMs();

/** The live age bound of one namespace's child log. */
const liveChildMaxAge = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .currentMaxAgeMs();

test('tightening moves only that namespace; the sibling and the root keep the global bound', () => {
  const clock = controllableClock(1_000);
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogMaxEntriesPerTopic: 5,
    durableLogMaxAgeMs: 10_000,
    now: clock.now,
  });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  for (let i = 0; i < 8; i += 1) {
    t1.publish('orders', `old-${i}`);
    t2.publish('orders', `old-${i}`);
    bus.publish('hot', `old-${i}`);
  }

  bus.reviseNamespaceDurableLogMaxAgeMs('t1', 1000, 'ops-oncall');

  // Only the target child log moves.
  assert.equal(liveChildMaxAge(bus, 't1'), 1000);
  assert.equal(liveChildMaxAge(bus, 't2'), 10_000);
  assert.equal(liveRootMaxAge(bus), 10_000);
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    namespace: 't1',
    previous: 10_000,
    current: 1000,
  });

  clock.nowMs = 5_000;
  for (let i = 0; i < 3; i += 1) {
    t1.publish('orders', `new-${i}`);
    t2.publish('orders', `new-${i}`);
    bus.publish('hot', `new-${i}`);
  }
  // The tightened namespace lost its 8 old records at its compact (age
  // 4000 > 1000); the sibling and the root kept them under the global
  // bound (age 4000 < 10000) and only count-trimmed to the newest 5.
  assert.deepEqual(
    readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload),
    ['new-0', 'new-1', 'new-2'],
  );
  assert.deepEqual(
    readBack(childDir(dir, 't2'), 't2/orders').map((r) => r.payload),
    ['old-6', 'old-7', 'new-0', 'new-1', 'new-2'],
  );
  assert.deepEqual(
    readBack(dir, 'hot').map((r) => r.payload),
    ['old-6', 'old-7', 'new-0', 'new-1', 'new-2'],
  );
  bus.close();
});

test('loosening lets the target keep records the tight global bound would evict', () => {
  const clock = controllableClock(1_000);
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogMaxEntriesPerTopic: 5,
    durableLogMaxAgeMs: 100,
    now: clock.now,
  });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  for (let i = 0; i < 8; i += 1) {
    t1.publish('orders', `old-${i}`);
    t2.publish('orders', `old-${i}`);
  }
  // The target namespace is loosened far past the tight global bound.
  bus.reviseNamespaceDurableLogMaxAgeMs('t1', 1000);
  clock.nowMs = 1_500;
  for (let i = 0; i < 3; i += 1) {
    t1.publish('orders', `new-${i}`);
    t2.publish('orders', `new-${i}`);
  }
  // Age 500: inside the loosened bound, outside the tight global one.
  assert.deepEqual(
    readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload),
    ['old-6', 'old-7', 'new-0', 'new-1', 'new-2'],
  );
  assert.deepEqual(
    readBack(childDir(dir, 't2'), 't2/orders').map((r) => r.payload),
    ['new-0', 'new-1', 'new-2'],
  );
  bus.close();
});

test('undefined clears the override and the namespace falls back to the live global value', () => {
  const clock = controllableClock(1_000);
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogMaxEntriesPerTopic: 5,
    durableLogMaxAgeMs: 10_000,
    now: clock.now,
  });
  const t1 = bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogMaxAgeMs('t1', 1000);
  // Move the global bound after installing the override, then clear:
  // the namespace must follow the *live* global value, not the one in
  // force when the override was installed.
  bus.setDurableLogMaxAgeMs(100);
  assert.equal(liveChildMaxAge(bus, 't1'), 1000);
  bus.reviseNamespaceDurableLogMaxAgeMs('t1', undefined, 'ops');
  assert.equal(liveChildMaxAge(bus, 't1'), 100);
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    namespace: 't1',
    previous: 1000,
    current: null,
  });
  for (let i = 0; i < 8; i += 1) t1.publish('orders', `old-${i}`);
  clock.nowMs = 1_500;
  for (let i = 0; i < 3; i += 1) t1.publish('orders', `new-${i}`);
  // Age 500 evicts under the live global bound of 100.
  assert.deepEqual(
    readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload),
    ['new-0', 'new-1', 'new-2'],
  );
  bus.close();
});

test('an overridden namespace ignores later global revisions while an uncovered namespace follows them', () => {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogMaxAgeMs: 10_000,
  });
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  bus.reviseNamespaceDurableLogMaxAgeMs('t1', 1000);
  bus.setDurableLogMaxAgeMs(100);
  // The override pins the namespace: the global move left it at 1000.
  assert.equal(liveChildMaxAge(bus, 't1'), 1000);
  // The uncovered sibling and the root followed the global move.
  assert.equal(liveChildMaxAge(bus, 't2'), 100);
  assert.equal(liveRootMaxAge(bus), 100);
  // The global move audited `retention_updated`, not a namespace event.
  assert.equal(audit(bus).length, 1);
  bus.close();
});

test('revision refuses without a durable log, for an unknown namespace, and for a namespace with no child log', () => {
  const noLog = new EventBus({});
  assert.throws(
    () => noLog.reviseNamespaceDurableLogMaxAgeMs('t1', 1000),
    /requires EventBusOptions\.durableLogDir to be set/,
  );

  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxAgeMs: 10_000 });
  assert.throws(
    () => bus.reviseNamespaceDurableLogMaxAgeMs('nope', 1000),
    /unknown namespace "nope"/,
  );

  // A namespace registered before the durable log was enabled has no
  // child log — its topics fell back to the root log.
  const early = new EventBus({});
  early.createNamespace('early');
  early.setDurableLog(freshDir());
  assert.throws(
    () => early.reviseNamespaceDurableLogMaxAgeMs('early', 1000),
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
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxAgeMs: 10_000 });
  bus.createNamespace('t1');
  for (const bad of [0, -5, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(
      () => bus.reviseNamespaceDurableLogMaxAgeMs('t1', bad),
      /maxAgeMs must be a positive finite number of milliseconds/,
    );
  }
  assert.throws(
    () => bus.reviseNamespaceDurableLogMaxAgeMs('t1', 1000, ''),
    RangeError,
  );
  assert.throws(
    () => bus.reviseNamespaceDurableLogMaxAgeMs('', 1000),
    RangeError,
  );
  assert.equal(liveChildMaxAge(bus, 't1'), 10_000);
  assert.equal(audit(bus).length, 0);
  bus.close();
});

test('re-affirming the current override is a no-op; installing the live global value pins the namespace', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxAgeMs: 10_000 });
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  bus.createNamespace('t3');
  bus.reviseNamespaceDurableLogMaxAgeMs('t1', 1000, 'ops');
  assert.equal(audit(bus).length, 1);
  // Re-affirming the override: no retune, no audit.
  bus.reviseNamespaceDurableLogMaxAgeMs('t1', 1000, 'ops');
  assert.equal(audit(bus).length, 1);
  // Clearing a namespace that holds no override: no audit either.
  bus.reviseNamespaceDurableLogMaxAgeMs('t3', undefined, 'ops');
  assert.equal(audit(bus).length, 1);
  // Installing the live global value still counts: it pins the
  // namespace against later global moves.
  bus.reviseNamespaceDurableLogMaxAgeMs('t2', 10_000, 'ops');
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    namespace: 't2',
    previous: 10_000,
    current: 10_000,
  });
  bus.setDurableLogMaxAgeMs(100);
  assert.equal(liveChildMaxAge(bus, 't1'), 1000);
  assert.equal(liveChildMaxAge(bus, 't2'), 10_000);
  assert.equal(liveChildMaxAge(bus, 't3'), 100);
  bus.close();
});

test('a deleted and re-registered namespace re-opens with its stored override', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir, durableLogMaxAgeMs: 10_000 });
  bus.createNamespace('cold');
  bus.reviseNamespaceDurableLogMaxAgeMs('cold', 1000);
  assert.equal(liveChildMaxAge(bus, 'cold'), 1000);
  bus.deleteNamespace('cold');
  bus.createNamespace('cold');
  // The stored override survived the delete: the child log re-opens
  // with 1000, not the bus-global 10000.
  assert.equal(liveChildMaxAge(bus, 'cold'), 1000);
  assert.equal(liveRootMaxAge(bus), 10_000);
  bus.close();
});
