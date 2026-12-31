import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import type { BusConfigSnapshot, DelayedKeyPriorityConfig } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-key delayed-delivery
 * priority rules (EB-730). The top-level `delayedKeyPriorities`
 * list round-trips the `setDelayedPriorityByKey` rules in
 * registration order (order decides which matching wildcard rule
 * wins, so it cannot nest under the per-pattern `topicRules`)
 * through export / apply / drift, so a restore never silently
 * drops the key-level anti-starvation ordering. Any finite number
 * is legal — negative and fractional values included — and a
 * registered 0 is a real rule (an exact-topic 0 still beats a
 * wildcard rule), so it must round-trip distinct from absence.
 * The pending delayed schedules themselves never travel.
 */

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

function snapshotWith(
  delayedKeyPriorities: DelayedKeyPriorityConfig[],
): BusConfigSnapshot {
  return {
    v: 1,
    exportedAt: 1,
    acl: [],
    namespaces: {},
    delayedKeyPriorities,
    publisherRateLimits: {},
    topicRules: {},
  };
}

/** Manually-advanced clock; due sweeps run at the start of every flush. */
function controllableClock(startMs = 1_000) {
  const clock = { nowMs: startMs, now: () => clock.nowMs };
  return clock;
}

/** One wildcard subscriber, so received order is exactly fan-out order. */
function observingBus(clock: { now: () => number }) {
  const bus = new EventBus({ now: clock.now });
  const received: string[] = [];
  bus.subscribe('*', (msg) => received.push(`${msg.topic}:${msg.payload as string}`));
  return { bus, received };
}

/** Advances the clock and triggers a sweep via a poke on an untracked topic. */
async function sweepAt(clock: { nowMs: number }, bus: EventBus, atMs: number) {
  clock.nowMs = atMs;
  bus.publish('__poke__', 'poke');
  await flush();
}

const delivered = (received: string[]) =>
  received.filter((entry) => !entry.startsWith('__poke__'));

test('exportBusConfig includes delayedKeyPriorities in registration order', () => {
  const bus = new EventBus();
  bus.setDelayedPriorityByKey('orders.*', 'k-1', 3);
  bus.setDelayedPriorityByKey('orders.eu', 'k-1', 0);
  bus.setDelayedPriorityByKey('bulk', 'k-2', -2.5);
  bus.setDelayedPriorityByKey('orders.eu', 'k-2', 7.5);
  // Re-setting a rule revises it in place; its slot does not move.
  bus.setDelayedPriorityByKey('orders.*', 'k-1', 4);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.delayedKeyPriorities, [
    { topicPattern: 'orders.*', key: 'k-1', priority: 4 },
    { topicPattern: 'orders.eu', key: 'k-1', priority: 0 },
    { topicPattern: 'bulk', key: 'k-2', priority: -2.5 },
    { topicPattern: 'orders.eu', key: 'k-2', priority: 7.5 },
  ]);
  // JSON round-trips exactly, order included.
  assert.deepEqual(
    JSON.parse(JSON.stringify(snap)).delayedKeyPriorities,
    snap.delayedKeyPriorities,
  );
});

test('applyConfig restores the rules and key priority beats topic priority in the same tick', async () => {
  const source = new EventBus();
  source.setDelayedTopicPriority('b', 10);
  source.setDelayedPriorityByKey('b', 'k', 20);
  const snap = source.exportBusConfig();

  const clock = controllableClock();
  const { bus, received } = observingBus(clock);
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, [
    'delayedKeyPriorities["b"]["k"]',
    'topicRules["b"].delayedTopicPriority',
  ]);
  assert.deepEqual(bus.exportBusConfig().delayedKeyPriorities, snap.delayedKeyPriorities);
  assert.deepEqual(bus.detectConfigDrift(), []);

  // Scheduled in reverse priority order; the restored key rule (20)
  // must fan out first, ahead of the topic rule (10) governing the
  // other key, ahead of the unruled topic (0).
  bus.publishDelayed('a', 'plain', { delayMs: 1000 });
  bus.publishDelayed('b', 'topic-only', { delayMs: 1000, key: 'j' });
  bus.publishDelayed('b', 'keyed', { delayMs: 1000, key: 'k' });
  await sweepAt(clock, bus, 2_000);
  assert.deepEqual(delivered(received), ['b:keyed', 'b:topic-only', 'a:plain']);
  assert.equal(bus.getStats().pendingDelayed, 0);
});

test('earliest-registered wildcard wins, and the round-trip does not flip it', async () => {
  const rules: DelayedKeyPriorityConfig[] = [
    { topicPattern: 'ev.*', key: 'k-e', priority: 1 },
    { topicPattern: '*.hot', key: 'k-e', priority: 9 },
    { topicPattern: 'mid', key: 'k-m', priority: 5 },
  ];
  const source = new EventBus();
  for (const r of rules) source.setDelayedPriorityByKey(r.topicPattern, r.key, r.priority);
  const snap = source.exportBusConfig();
  assert.deepEqual(snap.delayedKeyPriorities, rules);

  const clock = controllableClock();
  const { bus, received } = observingBus(clock);
  bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(bus.exportBusConfig().delayedKeyPriorities, rules);

  // 'ev.hot' matches both wildcards; the earliest-registered
  // ('ev.*', 1) governs, so 'mid' (5) fans out first. Had the
  // restore re-sorted the list, '*.hot' (9) would win instead.
  bus.publishDelayed('ev.hot', 'e', { delayMs: 1000, key: 'k-e' });
  bus.publishDelayed('mid', 'm', { delayMs: 1000, key: 'k-m' });
  await sweepAt(clock, bus, 2_000);
  assert.deepEqual(delivered(received), ['mid:m', 'ev.hot:e']);
});

test('a pure reorder drifts as one order change and applying it flips the wildcard winner', async () => {
  const ev: DelayedKeyPriorityConfig = { topicPattern: 'ev.*', key: 'k-e', priority: 1 };
  const hot: DelayedKeyPriorityConfig = { topicPattern: '*.hot', key: 'k-e', priority: 9 };
  const mid: DelayedKeyPriorityConfig = { topicPattern: 'mid', key: 'k-m', priority: 5 };
  const clock = controllableClock();
  const { bus, received } = observingBus(clock);
  bus.applyConfig(snapshotWith([ev, hot, mid]));
  assert.deepEqual(bus.exportBusConfig().delayedKeyPriorities, [ev, hot, mid]);

  // Same rules, swapped wildcard priority: drift is the single
  // bare-section order change carrying the ordered key lists.
  const drift = bus.detectConfigDrift(snapshotWith([hot, ev, mid]));
  assert.deepEqual(drift, [
    {
      path: 'delayedKeyPriorities',
      expected: [
        { topicPattern: '*.hot', key: 'k-e' },
        { topicPattern: 'ev.*', key: 'k-e' },
        { topicPattern: 'mid', key: 'k-m' },
      ],
      actual: [
        { topicPattern: 'ev.*', key: 'k-e' },
        { topicPattern: '*.hot', key: 'k-e' },
        { topicPattern: 'mid', key: 'k-m' },
      ],
    },
  ]);

  const result = bus.applyConfig(snapshotWith([hot, ev, mid]));
  assert.deepEqual(result.applied, ['delayedKeyPriorities']);
  assert.deepEqual(bus.exportBusConfig().delayedKeyPriorities, [hot, ev, mid]);
  assert.deepEqual(bus.detectConfigDrift(), []);

  // Now '*.hot' (9) is the earliest matching wildcard, so 'ev.hot'
  // fans out ahead of 'mid' (5) — the winner really flipped, and
  // no priority value was touched by the reorder.
  bus.publishDelayed('mid', 'm', { delayMs: 1000, key: 'k-m' });
  bus.publishDelayed('ev.hot', 'e', { delayMs: 1000, key: 'k-e' });
  await sweepAt(clock, bus, 2_000);
  assert.deepEqual(delivered(received), ['ev.hot:e', 'mid:m']);

  // A new rule inserted ahead of surviving rules also lands in
  // snapshot order (the setter only appends, so the insertion
  // carries an order change to re-sequence the table).
  const other = new EventBus();
  const rule = (topicPattern: string, priority: number): DelayedKeyPriorityConfig => ({
    topicPattern,
    key: 'k',
    priority,
  });
  other.applyConfig(snapshotWith([rule('a', 1), rule('c', 3)]));
  const inserted = other.applyConfig(
    snapshotWith([rule('a', 1), rule('b', 2), rule('c', 3)]),
  );
  assert.deepEqual(inserted.applied, ['delayedKeyPriorities["b"]["k"]', 'delayedKeyPriorities']);
  assert.deepEqual(other.exportBusConfig().delayedKeyPriorities, [
    rule('a', 1),
    rule('b', 2),
    rule('c', 3),
  ]);
  assert.deepEqual(other.detectConfigDrift(), []);
});

test('detectConfigDrift reports a changed value and a removal', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith([
      { topicPattern: 'a', key: 'k-1', priority: 2 },
      { topicPattern: 'b', key: 'k-2', priority: 0 },
    ]),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setDelayedPriorityByKey('a', 'k-1', 5);
  bus.clearDelayedPriorityByKey('b', 'k-2');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'delayedKeyPriorities["a"]["k-1"]');
  assert.deepEqual(drift[0].expected, { topicPattern: 'a', key: 'k-1', priority: 2 });
  assert.deepEqual(drift[0].actual, { topicPattern: 'a', key: 'k-1', priority: 5 });
  assert.equal(drift[1].path, 'delayedKeyPriorities["b"]["k-2"]');
  assert.deepEqual(drift[1].expected, { topicPattern: 'b', key: 'k-2', priority: 0 });
  assert.equal(drift[1].actual, undefined);
});

test('snapshots with illegal delayedKeyPriorities values are rejected without mutating', () => {
  const bus = new EventBus();
  bus.setDelayedPriorityByKey('a', 'k', 2);
  const illegal: unknown[] = [
    'a',
    {},
    [null],
    ['a'],
    [{ topicPattern: '', key: 'k', priority: 1 }],
    [{ topicPattern: 42, key: 'k', priority: 1 }],
    [{ key: 'k', priority: 1 }],
    [{ topicPattern: 'a', key: '', priority: 1 }],
    [{ topicPattern: 'a', key: 42, priority: 1 }],
    [{ topicPattern: 'a', priority: 1 }],
    [{ topicPattern: 'a', key: 'k', priority: NaN }],
    [{ topicPattern: 'a', key: 'k', priority: Infinity }],
    [{ topicPattern: 'a', key: 'k', priority: -Infinity }],
    [{ topicPattern: 'a', key: 'k', priority: '5' }],
    [{ topicPattern: 'a', key: 'k' }],
    // Duplicate (topicPattern, key) entries.
    [
      { topicPattern: 'a', key: 'k', priority: 1 },
      { topicPattern: 'a', key: 'k', priority: 2 },
    ],
  ];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig({
          ...snapshotWith([]),
          delayedKeyPriorities: value as never,
        }),
      (err) => err instanceof TypeError || err instanceof RangeError,
      JSON.stringify(value),
    );
  }
  assert.deepEqual(bus.exportBusConfig().delayedKeyPriorities, [
    { topicPattern: 'a', key: 'k', priority: 2 },
  ]);
});

test('dryRun reports the rule change without mutating', () => {
  const bus = new EventBus();
  bus.setDelayedPriorityByKey('a', 'k', 2);
  const result = bus.applyConfig(
    snapshotWith([{ topicPattern: 'a', key: 'k', priority: 5 }]),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'delayedKeyPriorities["a"]["k"]',
      kind: 'delayedKeyPriority',
      before: { topicPattern: 'a', key: 'k', priority: 2 },
      after: { topicPattern: 'a', key: 'k', priority: 5 },
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().delayedKeyPriorities, [
    { topicPattern: 'a', key: 'k', priority: 2 },
  ]);
});

test('an old snapshot without the section clears live rules on apply', () => {
  const clock = controllableClock();
  const bus = new EventBus({ now: clock.now });
  bus.setDelayedPriorityByKey('b', 'k', 20);
  bus.publishDelayed('b', 'x', { delayMs: 1000, key: 'k' });
  assert.equal(bus.listDelayed()[0].priority, 20);

  // A pre-EB-730 snapshot has no delayedKeyPriorities section at
  // all: it still applies cleanly, and the absent section means
  // no rules — the live rule is cleared, not silently kept.
  const oldSnapshot: BusConfigSnapshot = {
    v: 1,
    exportedAt: 1,
    acl: [],
    namespaces: {},
    publisherRateLimits: {},
    topicRules: {},
  };
  const result = bus.applyConfig(oldSnapshot);
  assert.deepEqual(result.applied, ['delayedKeyPriorities["b"]["k"]']);
  assert.deepEqual(bus.exportBusConfig().delayedKeyPriorities, []);
  assert.equal(bus.listDelayed()[0].priority, 0);
});

test('an empty rule table exports as [] and round-trips with no rules', () => {
  const bus = new EventBus();
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.delayedKeyPriorities, []);

  const restored = new EventBus();
  const result = restored.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, []);
  assert.deepEqual(restored.exportBusConfig().delayedKeyPriorities, []);
  assert.deepEqual(restored.detectConfigDrift(), []);
});
