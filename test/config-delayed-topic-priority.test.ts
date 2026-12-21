import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: delayed-delivery topic
 * priority rule (EB-676). `TopicRuleConfig.delayedTopicPriority`
 * round-trips the `setDelayedTopicPriority` same-tick fan-out
 * priority through export / apply / drift, so a restore never
 * silently drops the anti-starvation ordering. Any finite number
 * is legal — negative values included — and a registered 0 is a
 * real rule (an exact-topic 0 still beats a wildcard rule), so it
 * must round-trip distinct from absence. The pending delayed
 * schedules themselves never travel.
 */

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

function snapshotWith(topicRules: BusConfigSnapshot['topicRules']): BusConfigSnapshot {
  return {
    v: 1,
    exportedAt: 1,
    acl: [],
    namespaces: {},
    publisherRateLimits: {},
    topicRules,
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

test('exportBusConfig includes delayedTopicPriority for exact and pattern rules', () => {
  const bus = new EventBus();
  bus.setDelayedTopicPriority('orders.eu', 10);
  bus.setDelayedTopicPriority('orders.*', 3);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['orders.eu'], { delayedTopicPriority: 10 });
  assert.deepEqual(snap.topicRules['orders.*'], { delayedTopicPriority: 3 });
  // Only the patterns as registered appear; no concrete topic rule is
  // invented from match resolution, and JSON round-trips exactly.
  assert.deepEqual(Object.keys(snap.topicRules), ['orders.*', 'orders.eu']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the rule and same-tick fan-out really reorders', async () => {
  const source = new EventBus();
  source.setDelayedTopicPriority('high', 10);
  const snap = source.exportBusConfig();

  const clock = controllableClock();
  const { bus, received } = observingBus(clock);
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["high"].delayedTopicPriority']);
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);

  // Low is scheduled first (heap order); the restored priority must
  // still fan the high-priority topic out first in the same sweep.
  bus.publishDelayed('low', 'low-msg', { delayMs: 1000 });
  bus.publishDelayed('high', 'high-msg', { delayMs: 1000 });
  await sweepAt(clock, bus, 2_000);
  assert.deepEqual(delivered(received), ['high:high-msg', 'low:low-msg']);
  assert.equal(bus.getStats().pendingDelayed, 0);
});

test('zero and negative priorities round-trip distinct from absence', async () => {
  const source = new EventBus();
  source.setDelayedTopicPriority('orders.*', 10);
  source.setDelayedTopicPriority('orders.eu', 0);
  source.setDelayedTopicPriority('bulk', -2.5);
  const snap = source.exportBusConfig();
  assert.deepEqual(snap.topicRules, {
    bulk: { delayedTopicPriority: -2.5 },
    'orders.*': { delayedTopicPriority: 10 },
    'orders.eu': { delayedTopicPriority: 0 },
  });

  const clock = controllableClock();
  const { bus, received } = observingBus(clock);
  bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);

  // The exact-topic 0 must survive: it beats the wildcard 10 for
  // orders.eu, so orders.us (wildcard 10) fans out first even though
  // orders.eu was scheduled first. Had the 0 been dropped as
  // "absent", both would resolve to 10 and heap order would win.
  bus.publishDelayed('orders.eu', 'eu-msg', { delayMs: 1000 });
  bus.publishDelayed('orders.us', 'us-msg', { delayMs: 1000 });
  await sweepAt(clock, bus, 2_000);
  assert.deepEqual(delivered(received), ['orders.us:us-msg', 'orders.eu:eu-msg']);
});

test('applyConfig clearing the rule really restores heap order', async () => {
  const clock = controllableClock();
  const { bus, received } = observingBus(clock);
  bus.setDelayedTopicPriority('high', 10);

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["high"].delayedTopicPriority']);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});

  bus.publishDelayed('low', 'low-msg', { delayMs: 1000 });
  bus.publishDelayed('high', 'high-msg', { delayMs: 1000 });
  await sweepAt(clock, bus, 2_000);
  assert.deepEqual(delivered(received), ['low:low-msg', 'high:high-msg']);
});

test('dryRun reports the rule change without mutating', () => {
  const bus = new EventBus();
  bus.setDelayedTopicPriority('t', 10);
  const result = bus.applyConfig(
    snapshotWith({ t: { delayedTopicPriority: -1 } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["t"].delayedTopicPriority',
      kind: 'topicRule',
      before: 10,
      after: -1,
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { delayedTopicPriority: 10 },
  });
});

test('detectConfigDrift reports rule changes and removals', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith({
      a: { delayedTopicPriority: 10 },
      b: { delayedTopicPriority: 0 },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setDelayedTopicPriority('a', 5);
  bus.clearDelayedTopicPriority('b');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].delayedTopicPriority');
  assert.equal(drift[0].expected, 10);
  assert.equal(drift[0].actual, 5);
  assert.equal(drift[1].path, 'topicRules["b"].delayedTopicPriority');
  assert.equal(drift[1].expected, 0);
  assert.equal(drift[1].actual, undefined);
});

test('snapshots with illegal delayedTopicPriority values are rejected without mutating', () => {
  const bus = new EventBus();
  bus.setDelayedTopicPriority('t', 10);
  const illegal: unknown[] = [null, '10', true, {}, [], NaN, Infinity, -Infinity];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            t: { delayedTopicPriority: value as number },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      String(value),
    );
  }
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { delayedTopicPriority: 10 },
  });
});

test('an old snapshot without delayedTopicPriority still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].retained'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('a mid-apply failure rolls the rule back to the old priority', () => {
  const bus = new EventBus();
  bus.setDelayedTopicPriority('a.**', 10);
  const before = bus.exportBusConfig();
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { delayedTopicPriority: 99 },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a.**"].delayedTopicPriority']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules['a.**'], {
    delayedTopicPriority: 10,
  });
});
