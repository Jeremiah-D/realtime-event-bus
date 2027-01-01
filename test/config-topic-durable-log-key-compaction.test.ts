import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-topic durable-log
 * key-compaction switch override (EB-736).
 * `TopicRuleConfig.topicDurableLogKeyCompaction` round-trips the
 * `setTopicDurableLogKeyCompaction` pin through export / apply /
 * drift, so restoring a bus never silently unpins every per-topic
 * switch back onto the live global switch. Only the switch
 * travels — never the compacted records or key index, and the
 * bus-wide switch itself is not snapshotted. A registered `false`
 * is a real pin, distinct from absence. Applying an override onto
 * a bus without a durable log fails closed (the setter throws,
 * the apply rolls back) instead of silently skipping it.
 */

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-config-topic-keycompaction-'));

function durableBus() {
  return new EventBus({ durableLogDir: freshDir() });
}

function snapshotWith(
  topicRules: BusConfigSnapshot['topicRules'],
): BusConfigSnapshot {
  return {
    v: 1,
    exportedAt: 1,
    acl: [],
    namespaces: {},
    publisherRateLimits: {},
    topicRules,
  };
}

test('exportBusConfig includes topicDurableLogKeyCompaction per concrete topic, false written out', () => {
  const bus = durableBus();
  bus.setTopicDurableLogKeyCompaction('orders.eu', false);
  bus.setTopicDurableLogKeyCompaction('audit', true);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['orders.eu'], { topicDurableLogKeyCompaction: false });
  assert.deepEqual(snap.topicRules['audit'], { topicDurableLogKeyCompaction: true });
  // Only the topics as registered appear, and JSON round-trips exactly
  // (false survives as false, never dropped as absent).
  assert.deepEqual(Object.keys(snap.topicRules), ['audit', 'orders.eu']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores a false pin and it resists a later global enable', () => {
  const source = durableBus();
  source.setTopicDurableLogKeyCompaction('orders', false);
  const snap = source.exportBusConfig();

  const bus = durableBus();
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["orders"].topicDurableLogKeyCompaction']);
  assert.equal(bus.getTopicDurableLogKeyCompaction('orders'), false);

  // The restored override is a pin, not a copy of the global flag:
  // enabling key compaction globally afterwards must not move it.
  bus.setDurableLogKeyCompaction(true);
  assert.equal(bus.getTopicDurableLogKeyCompaction('orders'), false);
  assert.deepEqual(bus.listTopicDurableLogKeyCompactions(), [
    { topic: 'orders', enabled: false },
  ]);
});

test('applyConfig restores a true pin and it resists a later global disable', () => {
  const bus = durableBus();
  bus.setDurableLogKeyCompaction(true);
  const result = bus.applyConfig(
    snapshotWith({ orders: { topicDurableLogKeyCompaction: true } }),
  );
  assert.deepEqual(result.applied, ['topicRules["orders"].topicDurableLogKeyCompaction']);
  assert.equal(bus.getTopicDurableLogKeyCompaction('orders'), true);

  bus.setDurableLogKeyCompaction(false);
  assert.equal(bus.getTopicDurableLogKeyCompaction('orders'), true);
  assert.deepEqual(bus.listTopicDurableLogKeyCompactions(), [
    { topic: 'orders', enabled: true },
  ]);
});

test('detectConfigDrift reports switch changes and removals', () => {
  const bus = durableBus();
  bus.applyConfig(
    snapshotWith({
      a: { topicDurableLogKeyCompaction: false },
      b: { topicDurableLogKeyCompaction: true },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicDurableLogKeyCompaction('a', true);
  bus.setTopicDurableLogKeyCompaction('b', undefined);
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].topicDurableLogKeyCompaction');
  assert.equal(drift[0].expected, false);
  assert.equal(drift[0].actual, true);
  assert.equal(drift[1].path, 'topicRules["b"].topicDurableLogKeyCompaction');
  assert.equal(drift[1].expected, true);
  assert.equal(drift[1].actual, undefined);
});

test('applying onto a bus without a durable log fails closed and rolls back', () => {
  const bus = new EventBus();
  const target = snapshotWith({
    'a.**': { ttlMs: 5_000 },
    'z-topic': { topicDurableLogKeyCompaction: false },
  });
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-topic"].topicDurableLogKeyCompaction');
      assert.match(err.message, /durableLogDir/);
      // The earlier ttlMs change applied, then rolled back.
      assert.deepEqual(err.applied, ['topicRules["a.**"].ttlMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
});

test('applyConfig clearing the override unpins back to the global switch', () => {
  const bus = durableBus();
  bus.setTopicDurableLogKeyCompaction('orders', false);

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["orders"].topicDurableLogKeyCompaction']);
  assert.equal(bus.getTopicDurableLogKeyCompaction('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.deepEqual(bus.listTopicDurableLogKeyCompactions(), []);
});

test('snapshots with illegal topicDurableLogKeyCompaction values are rejected without mutating', () => {
  const bus = durableBus();
  bus.setTopicDurableLogKeyCompaction('orders', false);
  const illegal: unknown[] = [null, 'true', 'false', 1, 0, {}, []];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            orders: { topicDurableLogKeyCompaction: value as boolean },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      String(value),
    );
  }
  assert.equal(bus.getTopicDurableLogKeyCompaction('orders'), false);
});

test('dryRun reports the switch change without mutating', () => {
  const bus = durableBus();
  bus.setTopicDurableLogKeyCompaction('orders', false);
  const result = bus.applyConfig(
    snapshotWith({ orders: { topicDurableLogKeyCompaction: true } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["orders"].topicDurableLogKeyCompaction',
      kind: 'topicRule',
      before: false,
      after: true,
    },
  ]);
  assert.equal(bus.getTopicDurableLogKeyCompaction('orders'), false);
});

test('an old snapshot without topicDurableLogKeyCompaction clears the live override', () => {
  const bus = durableBus();
  bus.setTopicDurableLogKeyCompaction('orders', false);
  // A pre-EB-736 snapshot carries no such field: applying it is a
  // desired state with no pin, so the live override clears rather
  // than surviving silently.
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["orders"].topicDurableLogKeyCompaction'));
  assert.equal(bus.getTopicDurableLogKeyCompaction('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('a mid-apply failure rolls the override back to the old pin', () => {
  const bus = durableBus();
  bus.setTopicDurableLogKeyCompaction('a-topic', false);
  const before = bus.exportBusConfig();
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a-topic': { topicDurableLogKeyCompaction: true },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a-topic"].topicDurableLogKeyCompaction']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.equal(bus.getTopicDurableLogKeyCompaction('a-topic'), false);
});
