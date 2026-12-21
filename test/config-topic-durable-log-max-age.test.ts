import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-topic durable-log
 * age-retention override (EB-678).
 * `TopicRuleConfig.topicDurableLogMaxAgeMs` round-trips the
 * `setTopicDurableLogMaxAgeMs` pin through export / apply / drift,
 * so restoring the bus-global `durableLogMaxAgeMs` never silently
 * unpins every per-topic bound. Only the bound travels — never the
 * already-evicted history. Applying an override onto a bus without
 * a durable log fails closed (the setter throws, the apply rolls
 * back) instead of silently skipping it.
 */

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-config-topic-maxage-'));

function durableBus(globalMaxAgeMs?: number) {
  return new EventBus({
    durableLogDir: freshDir(),
    ...(globalMaxAgeMs === undefined ? {} : { durableLogMaxAgeMs: globalMaxAgeMs }),
  });
}

function snapshotWith(
  topicRules: BusConfigSnapshot['topicRules'],
  durableLogMaxAgeMs?: number,
): BusConfigSnapshot {
  return {
    v: 1,
    exportedAt: 1,
    acl: [],
    namespaces: {},
    publisherRateLimits: {},
    ...(durableLogMaxAgeMs === undefined ? {} : { durableLogMaxAgeMs }),
    topicRules,
  };
}

test('exportBusConfig includes topicDurableLogMaxAgeMs per concrete topic', () => {
  const bus = durableBus(10_000);
  bus.setTopicDurableLogMaxAgeMs('orders.eu', 5_000);
  bus.setTopicDurableLogMaxAgeMs('audit', 60_000);
  const snap = bus.exportBusConfig();
  assert.equal(snap.durableLogMaxAgeMs, 10_000);
  assert.deepEqual(snap.topicRules['orders.eu'], { topicDurableLogMaxAgeMs: 5_000 });
  assert.deepEqual(snap.topicRules['audit'], { topicDurableLogMaxAgeMs: 60_000 });
  // Only the topics as registered appear, and JSON round-trips exactly.
  assert.deepEqual(Object.keys(snap.topicRules), ['audit', 'orders.eu']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the pin and it survives later global moves', () => {
  const source = durableBus(10_000);
  source.setTopicDurableLogMaxAgeMs('orders', 5_000);
  const snap = source.exportBusConfig();

  const bus = durableBus(10_000);
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["orders"].topicDurableLogMaxAgeMs']);
  assert.equal(bus.getTopicDurableLogMaxAgeMs('orders'), 5_000);

  // The restored override is a pin, not a copy of the global value:
  // moving the global bound afterwards must not move the topic.
  bus.setDurableLogMaxAgeMs(20_000);
  assert.equal(bus.getDurableLogMaxAgeMs(), 20_000);
  assert.equal(bus.getTopicDurableLogMaxAgeMs('orders'), 5_000);
});

test('global bound lands before the override on apply', () => {
  const bus = durableBus(10_000);
  const result = bus.applyConfig(
    snapshotWith({ orders: { topicDurableLogMaxAgeMs: 5_000 } }, 20_000),
  );
  assert.deepEqual(result.applied, [
    'durableLogMaxAgeMs',
    'topicRules["orders"].topicDurableLogMaxAgeMs',
  ]);
  assert.equal(bus.getDurableLogMaxAgeMs(), 20_000);
  assert.equal(bus.getTopicDurableLogMaxAgeMs('orders'), 5_000);
});

test('applyConfig clearing the override unpins back to the global bound', () => {
  const bus = durableBus(10_000);
  bus.setTopicDurableLogMaxAgeMs('orders', 5_000);

  const result = bus.applyConfig(snapshotWith({}, 10_000));
  assert.deepEqual(result.applied, ['topicRules["orders"].topicDurableLogMaxAgeMs']);
  assert.equal(bus.getTopicDurableLogMaxAgeMs('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.deepEqual(bus.listTopicDurableLogMaxAgeMs(), []);
});

test('applying onto a bus without a durable log fails closed and rolls back', () => {
  const bus = new EventBus();
  const target = snapshotWith({
    'a.**': { ttlMs: 5_000 },
    'z-topic': { topicDurableLogMaxAgeMs: 60_000 },
  });
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-topic"].topicDurableLogMaxAgeMs');
      assert.match(err.message, /durableLogDir/);
      // The earlier ttlMs change applied, then rolled back.
      assert.deepEqual(err.applied, ['topicRules["a.**"].ttlMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
});

test('dryRun reports the override change without mutating', () => {
  const bus = durableBus(10_000);
  bus.setTopicDurableLogMaxAgeMs('orders', 5_000);
  const result = bus.applyConfig(
    snapshotWith({ orders: { topicDurableLogMaxAgeMs: 7_500 } }, 10_000),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["orders"].topicDurableLogMaxAgeMs',
      kind: 'topicRule',
      before: 5_000,
      after: 7_500,
    },
  ]);
  assert.equal(bus.getTopicDurableLogMaxAgeMs('orders'), 5_000);
});

test('detectConfigDrift reports override changes and removals', () => {
  const bus = durableBus(10_000);
  bus.applyConfig(
    snapshotWith(
      {
        a: { topicDurableLogMaxAgeMs: 5_000 },
        b: { topicDurableLogMaxAgeMs: 6_000 },
      },
      10_000,
    ),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicDurableLogMaxAgeMs('a', 4_000);
  bus.setTopicDurableLogMaxAgeMs('b', undefined);
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].topicDurableLogMaxAgeMs');
  assert.equal(drift[0].expected, 5_000);
  assert.equal(drift[0].actual, 4_000);
  assert.equal(drift[1].path, 'topicRules["b"].topicDurableLogMaxAgeMs');
  assert.equal(drift[1].expected, 6_000);
  assert.equal(drift[1].actual, undefined);
});

test('snapshots with illegal topicDurableLogMaxAgeMs values are rejected without mutating', () => {
  const bus = durableBus(10_000);
  bus.setTopicDurableLogMaxAgeMs('orders', 5_000);
  const illegal: unknown[] = [null, '5000', true, {}, [], 0, -1, NaN, Infinity, -Infinity];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith(
            { orders: { topicDurableLogMaxAgeMs: value as number } },
            10_000,
          ),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      String(value),
    );
  }
  assert.equal(bus.getTopicDurableLogMaxAgeMs('orders'), 5_000);
});

test('an old snapshot without topicDurableLogMaxAgeMs still applies cleanly', () => {
  const bus = durableBus(10_000);
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } }, 10_000);
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].retained'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('a mid-apply failure rolls the override back to the old pin', () => {
  const bus = durableBus(10_000);
  bus.setTopicDurableLogMaxAgeMs('a-topic', 5_000);
  const before = bus.exportBusConfig();
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a-topic': { topicDurableLogMaxAgeMs: 9_000 },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a-topic"].topicDurableLogMaxAgeMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.equal(bus.getTopicDurableLogMaxAgeMs('a-topic'), 5_000);
});
