import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-key delayed-delivery
 * capacity budgets (EB-729). `TopicRuleConfig.keyDelayedCapacity`
 * round-trips the `setKeyDelayedCapacity` budgets through export /
 * apply / drift, so a restore never silently drops the backpressure
 * guard against a hot key piling up pending timer schedules. Only
 * the budgets travel — never the pending schedules or rejection
 * counters — and a registered 0 (refuse every new schedule for that
 * key) is distinct from the key's absence (unlimited).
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

test('exportBusConfig includes keyDelayedCapacity, with 0 and multiple keys/topics', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setKeyDelayedCapacity('orders.eu', 'cust-b', 25);
  bus.setKeyDelayedCapacity('orders.eu', 'cust-a', 0);
  bus.setKeyDelayedCapacity('orders.us', 'cust-a', 3);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules, {
    'orders.eu': { keyDelayedCapacity: { 'cust-a': 0, 'cust-b': 25 } },
    'orders.us': { keyDelayedCapacity: { 'cust-a': 3 } },
  });
  // Keys export in sorted order for deterministic output.
  assert.deepEqual(Object.keys(snap.topicRules['orders.eu'].keyDelayedCapacity ?? {}), [
    'cust-a',
    'cust-b',
  ]);
  // JSON round-trips exactly; no pending schedules or counters travel.
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the budgets onto a new bus and the per-key gate really bites', () => {
  const source = new EventBus({ now: controllableClock().now });
  source.setKeyDelayedCapacity('hot', 'k', 1);
  source.setKeyDelayedCapacity('hot', 'frozen', 0);
  const snap = source.exportBusConfig();

  const bus = new EventBus({ now: controllableClock().now });
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["hot"].keyDelayedCapacity']);
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);
  assert.equal(bus.getKeyDelayedCapacity('hot', 'k'), 1);
  assert.equal(bus.getKeyDelayedCapacity('hot', 'frozen'), 0);

  // The restored budgets gate for real: one pending schedule fills
  // key 'k', the next is refused; 'frozen' refuses everything; a
  // different key on the same topic stays unlimited.
  assert.ok(bus.publishDelayed('hot', 'a', { delayMs: 1000, key: 'k' }) !== undefined);
  assert.equal(bus.publishDelayed('hot', 'b', { delayMs: 1000, key: 'k' }), undefined);
  assert.equal(bus.publishDelayed('hot', 'a', { delayMs: 1000, key: 'frozen' }), undefined);
  assert.ok(bus.publishDelayed('hot', 'a', { delayMs: 1000, key: 'other' }) !== undefined);
  assert.equal(bus.getStats().pendingDelayed, 2);
});

test('detectConfigDrift reports budget changes, key additions, and key removals', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.applyConfig(
    snapshotWith({
      a: { keyDelayedCapacity: { k: 10, gone: 0 } },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setKeyDelayedCapacity('a', 'k', 4);
  bus.setKeyDelayedCapacity('a', 'gone', undefined);
  bus.setKeyDelayedCapacity('a', 'new', 7);
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 1);
  assert.equal(drift[0].path, 'topicRules["a"].keyDelayedCapacity');
  assert.deepEqual(drift[0].expected, { gone: 0, k: 10 });
  assert.deepEqual(drift[0].actual, { k: 4, new: 7 });
});

test('applying a tighter per-key budget never evicts pending schedules', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setKeyDelayedCapacity('t', 'k', 3);
  const a = bus.publishDelayed('t', 'a', { delayMs: 1000, key: 'k' }) as string;
  const b = bus.publishDelayed('t', 'b', { delayMs: 1000, key: 'k' }) as string;
  assert.equal(bus.getStats().pendingDelayed, 2);

  const result = bus.applyConfig(snapshotWith({ t: { keyDelayedCapacity: { k: 1 } } }));
  assert.deepEqual(result.applied, ['topicRules["t"].keyDelayedCapacity']);
  assert.equal(bus.getKeyDelayedCapacity('t', 'k'), 1);
  // Both schedules survive the tightening and still block new ones
  // for that key until the pending count drains below the budget.
  assert.equal(bus.getStats().pendingDelayed, 2);
  assert.equal(bus.publishDelayed('t', 'c', { delayMs: 1000, key: 'k' }), undefined);
  assert.ok(bus.publishDelayed('t', 'c', { delayMs: 1000, key: 'j' }) !== undefined);
  assert.equal(bus.cancelDelayed(a), true);
  assert.equal(bus.publishDelayed('t', 'c', { delayMs: 1000, key: 'k' }), undefined, 'still at cap');
  assert.equal(bus.cancelDelayed(b), true);
  assert.ok(bus.publishDelayed('t', 'c', { delayMs: 1000, key: 'k' }) !== undefined);
});

test('applyConfig removing the whole table clears every key back to unlimited', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setKeyDelayedCapacity('t', 'k', 0);
  bus.setKeyDelayedCapacity('t', 'j', 0);
  assert.equal(bus.publishDelayed('t', 'a', { delayMs: 1000, key: 'k' }), undefined);

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["t"].keyDelayedCapacity']);
  assert.equal(bus.getKeyDelayedCapacity('t', 'k'), undefined);
  assert.equal(bus.getKeyDelayedCapacity('t', 'j'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.ok(bus.publishDelayed('t', 'a', { delayMs: 1000, key: 'k' }) !== undefined);
  assert.ok(bus.publishDelayed('t', 'b', { delayMs: 1000, key: 'j' }) !== undefined);
});

test('applyConfig reconciles keys: dropped keys clear, carried keys install', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setKeyDelayedCapacity('t', 'keep', 5);
  bus.setKeyDelayedCapacity('t', 'drop', 5);
  const result = bus.applyConfig(
    snapshotWith({ t: { keyDelayedCapacity: { keep: 2, added: 0 } } }),
  );
  assert.deepEqual(result.applied, ['topicRules["t"].keyDelayedCapacity']);
  assert.equal(bus.getKeyDelayedCapacity('t', 'keep'), 2);
  assert.equal(bus.getKeyDelayedCapacity('t', 'drop'), undefined);
  assert.equal(bus.getKeyDelayedCapacity('t', 'added'), 0);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { keyDelayedCapacity: { added: 0, keep: 2 } },
  });
});

test('snapshots with illegal keyDelayedCapacity values are rejected without mutating', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setKeyDelayedCapacity('t', 'k', 2);
  const illegal: unknown[] = [
    { k: -1 },
    { k: 1.5 },
    { k: NaN },
    { k: Infinity },
    { k: '2' },
    { k: null },
    {},
    { '': 1 },
    [],
    'k',
    null,
    2,
  ];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            t: { keyDelayedCapacity: value as never },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      JSON.stringify(value),
    );
  }
  assert.equal(bus.getKeyDelayedCapacity('t', 'k'), 2);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { keyDelayedCapacity: { k: 2 } },
  });
});

test('dryRun reports the budget change without mutating', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setKeyDelayedCapacity('t', 'k', 2);
  const result = bus.applyConfig(snapshotWith({ t: { keyDelayedCapacity: { k: 0 } } }), {
    dryRun: true,
  });
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["t"].keyDelayedCapacity',
      kind: 'topicRule',
      before: { k: 2 },
      after: { k: 0 },
    },
  ]);
  assert.equal(bus.getKeyDelayedCapacity('t', 'k'), 2);
});

test('an old snapshot without keyDelayedCapacity clears the live budgets', () => {
  const bus = new EventBus({ now: controllableClock().now });
  bus.setKeyDelayedCapacity('t', 'k', 5);
  // A snapshot written before EB-729: the topic carries other rules
  // but no per-key budget field, so applying it removes the budgets.
  const oldSnapshot = snapshotWith({ t: { ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["t"].keyDelayedCapacity'));
  assert.equal(bus.getKeyDelayedCapacity('t', 'k'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { ttlMs: 5_000 },
  });
});
