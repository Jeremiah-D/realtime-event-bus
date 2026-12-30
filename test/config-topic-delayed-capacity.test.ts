import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-topic delayed-delivery
 * capacity budget (EB-728). `TopicRuleConfig.topicDelayedCapacity`
 * round-trips the `setTopicDelayedCapacity` budget through export /
 * apply / drift, so a restore never silently drops the backpressure
 * guard against timer-heap pile-up. Only the budget travels — never
 * the pending schedules or rejection counters — and a registered 0
 * (refuse every new schedule) is distinct from absence (unlimited).
 */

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

/** A manually-advanced clock so pending schedules never fire mid-test. */
function controllableClock(startMs = 1_000) {
  const clock = { nowMs: startMs, now: () => clock.nowMs };
  return clock;
}

test('exportBusConfig includes topicDelayedCapacity, with 0 distinct from absence', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setTopicDelayedCapacity('orders.eu', 25);
  bus.setTopicDelayedCapacity('orders.us', 0);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules, {
    'orders.eu': { topicDelayedCapacity: 25 },
    'orders.us': { topicDelayedCapacity: 0 },
  });
  // JSON round-trips exactly; no pending schedules or counters travel.
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the budget onto a new bus and the gate really bites', () => {
  const source = new EventBus({ now: controllableClock().now });
  source.setTopicDelayedCapacity('hot', 1);
  source.setTopicDelayedCapacity('frozen', 0);
  const snap = source.exportBusConfig();

  const bus = new EventBus({ now: controllableClock().now });
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, [
    'topicRules["frozen"].topicDelayedCapacity',
    'topicRules["hot"].topicDelayedCapacity',
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);
  assert.equal(bus.getTopicDelayedCapacity('hot'), 1);
  assert.equal(bus.getTopicDelayedCapacity('frozen'), 0);

  // The restored budgets gate for real: one pending schedule fills
  // 'hot', the next is refused; 'frozen' refuses everything; an
  // unbudgeted topic stays unlimited.
  assert.ok(bus.publishDelayed('hot', 'a', { delayMs: 1000 }) !== undefined);
  assert.equal(bus.publishDelayed('hot', 'b', { delayMs: 1000 }), undefined);
  assert.equal(bus.publishDelayed('frozen', 'a', { delayMs: 1000 }), undefined);
  assert.ok(bus.publishDelayed('cold', 'a', { delayMs: 1000 }) !== undefined);
  assert.equal(bus.getStats().pendingDelayed, 2);
});

test('detectConfigDrift reports budget changes and removals', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.applyConfig(
    snapshotWith({
      a: { topicDelayedCapacity: 10 },
      b: { topicDelayedCapacity: 0 },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicDelayedCapacity('a', 4);
  bus.setTopicDelayedCapacity('b', undefined);
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].topicDelayedCapacity');
  assert.equal(drift[0].expected, 10);
  assert.equal(drift[0].actual, 4);
  assert.equal(drift[1].path, 'topicRules["b"].topicDelayedCapacity');
  assert.equal(drift[1].expected, 0);
  assert.equal(drift[1].actual, undefined);
});

test('applying a tighter budget never evicts pending schedules', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setTopicDelayedCapacity('t', 3);
  const a = bus.publishDelayed('t', 'a', { delayMs: 1000 }) as string;
  const b = bus.publishDelayed('t', 'b', { delayMs: 1000 }) as string;
  assert.equal(bus.getStats().pendingDelayed, 2);

  const result = bus.applyConfig(snapshotWith({ t: { topicDelayedCapacity: 1 } }));
  assert.deepEqual(result.applied, ['topicRules["t"].topicDelayedCapacity']);
  assert.equal(bus.getTopicDelayedCapacity('t'), 1);
  // Both schedules survive the tightening and still block new ones
  // until the pending count drains below the new budget.
  assert.equal(bus.getStats().pendingDelayed, 2);
  assert.equal(bus.publishDelayed('t', 'c', { delayMs: 1000 }), undefined);
  assert.equal(bus.cancelDelayed(a), true);
  assert.equal(bus.publishDelayed('t', 'c', { delayMs: 1000 }), undefined, 'still at cap');
  assert.equal(bus.cancelDelayed(b), true);
  assert.ok(bus.publishDelayed('t', 'c', { delayMs: 1000 }) !== undefined);
});

test('applyConfig removing the rule clears the budget back to unlimited', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setTopicDelayedCapacity('t', 0);
  assert.equal(bus.publishDelayed('t', 'a', { delayMs: 1000 }), undefined);

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["t"].topicDelayedCapacity']);
  assert.equal(bus.getTopicDelayedCapacity('t'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.ok(bus.publishDelayed('t', 'a', { delayMs: 1000 }) !== undefined);
  assert.ok(bus.publishDelayed('t', 'b', { delayMs: 1000 }) !== undefined);
});

test('snapshots with illegal topicDelayedCapacity values are rejected without mutating', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setTopicDelayedCapacity('t', 2);
  const illegal: unknown[] = [-1, 1.5, NaN, Infinity, '2', null, true, {}];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            t: { topicDelayedCapacity: value as never },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      JSON.stringify(value),
    );
  }
  assert.equal(bus.getTopicDelayedCapacity('t'), 2);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { topicDelayedCapacity: 2 },
  });
});

test('dryRun reports the budget change without mutating', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setTopicDelayedCapacity('t', 2);
  const result = bus.applyConfig(snapshotWith({ t: { topicDelayedCapacity: 0 } }), {
    dryRun: true,
  });
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["t"].topicDelayedCapacity',
      kind: 'topicRule',
      before: 2,
      after: 0,
    },
  ]);
  assert.equal(bus.getTopicDelayedCapacity('t'), 2);
});

test('an old snapshot without topicDelayedCapacity clears the live budget', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setTopicDelayedCapacity('t', 5);
  // A snapshot written before EB-728: the topic carries other rules
  // but no budget field, so applying it removes the live budget.
  const oldSnapshot = snapshotWith({ t: { ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["t"].topicDelayedCapacity'));
  assert.equal(bus.getTopicDelayedCapacity('t'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { ttlMs: 5_000 },
  });
});
