import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-topic durable-log
 * retained-entry override (EB-731).
 * `TopicRuleConfig.topicDurableLogMaxEntries` round-trips the
 * `setTopicDurableLogMaxEntriesPerTopic` pin through export /
 * apply / drift, so restoring a bus never silently unpins every
 * per-topic entry bound back onto the live global bound. Only the
 * bound travels — never the already-evicted history, and the
 * bus-wide entry bound itself is not snapshotted. Applying an
 * override onto a bus without a durable log fails closed (the
 * setter throws, the apply rolls back) instead of silently
 * skipping it.
 */

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-config-topic-maxentries-'));

function durableBus(globalMaxEntries?: number) {
  return new EventBus({
    durableLogDir: freshDir(),
    ...(globalMaxEntries === undefined
      ? {}
      : { durableLogMaxEntriesPerTopic: globalMaxEntries }),
  });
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

test('exportBusConfig includes topicDurableLogMaxEntries per concrete topic', () => {
  const bus = durableBus(1_000);
  bus.setTopicDurableLogMaxEntriesPerTopic('orders.eu', 50);
  bus.setTopicDurableLogMaxEntriesPerTopic('audit', 5_000);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['orders.eu'], { topicDurableLogMaxEntries: 50 });
  assert.deepEqual(snap.topicRules['audit'], { topicDurableLogMaxEntries: 5_000 });
  // Only the topics as registered appear, and JSON round-trips exactly.
  assert.deepEqual(Object.keys(snap.topicRules), ['audit', 'orders.eu']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the pin and it survives later global moves', () => {
  const source = durableBus(1_000);
  source.setTopicDurableLogMaxEntriesPerTopic('orders', 50);
  const snap = source.exportBusConfig();

  const bus = durableBus(1_000);
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["orders"].topicDurableLogMaxEntries']);
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('orders'), 50);

  // The restored override is a pin, not a copy of the global value:
  // moving the global bound afterwards must not move the topic.
  bus.setDurableLogMaxEntriesPerTopic(2_000);
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('orders'), 50);
  assert.deepEqual(bus.listTopicDurableLogMaxEntriesPerTopic(), [
    { topic: 'orders', maxEntriesPerTopic: 50 },
  ]);
});

test('detectConfigDrift reports override changes and removals', () => {
  const bus = durableBus(1_000);
  bus.applyConfig(
    snapshotWith({
      a: { topicDurableLogMaxEntries: 50 },
      b: { topicDurableLogMaxEntries: 60 },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicDurableLogMaxEntriesPerTopic('a', 40);
  bus.setTopicDurableLogMaxEntriesPerTopic('b', undefined);
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].topicDurableLogMaxEntries');
  assert.equal(drift[0].expected, 50);
  assert.equal(drift[0].actual, 40);
  assert.equal(drift[1].path, 'topicRules["b"].topicDurableLogMaxEntries');
  assert.equal(drift[1].expected, 60);
  assert.equal(drift[1].actual, undefined);
});

test('applying onto a bus without a durable log fails closed and rolls back', () => {
  const bus = new EventBus();
  const target = snapshotWith({
    'a.**': { ttlMs: 5_000 },
    'z-topic': { topicDurableLogMaxEntries: 50 },
  });
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-topic"].topicDurableLogMaxEntries');
      assert.match(err.message, /durableLogDir/);
      // The earlier ttlMs change applied, then rolled back.
      assert.deepEqual(err.applied, ['topicRules["a.**"].ttlMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
});

test('applyConfig clearing the override unpins back to the global bound', () => {
  const bus = durableBus(1_000);
  bus.setTopicDurableLogMaxEntriesPerTopic('orders', 50);

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["orders"].topicDurableLogMaxEntries']);
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.deepEqual(bus.listTopicDurableLogMaxEntriesPerTopic(), []);
});

test('snapshots with illegal topicDurableLogMaxEntries values are rejected without mutating', () => {
  const bus = durableBus(1_000);
  bus.setTopicDurableLogMaxEntriesPerTopic('orders', 50);
  const illegal: unknown[] = [null, '50', true, {}, [], 0, -1, 1.5, NaN, Infinity];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            orders: { topicDurableLogMaxEntries: value as number },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      String(value),
    );
  }
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('orders'), 50);
});

test('dryRun reports the override change without mutating', () => {
  const bus = durableBus(1_000);
  bus.setTopicDurableLogMaxEntriesPerTopic('orders', 50);
  const result = bus.applyConfig(
    snapshotWith({ orders: { topicDurableLogMaxEntries: 75 } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["orders"].topicDurableLogMaxEntries',
      kind: 'topicRule',
      before: 50,
      after: 75,
    },
  ]);
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('orders'), 50);
});

test('an old snapshot without topicDurableLogMaxEntries clears the live override', () => {
  const bus = durableBus(1_000);
  bus.setTopicDurableLogMaxEntriesPerTopic('orders', 50);
  // A pre-EB-731 snapshot carries no such field: applying it is a
  // desired state with no pin, so the live override clears rather
  // than surviving silently.
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["orders"].topicDurableLogMaxEntries'));
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('a mid-apply failure rolls the override back to the old pin', () => {
  const bus = durableBus(1_000);
  bus.setTopicDurableLogMaxEntriesPerTopic('a-topic', 50);
  const before = bus.exportBusConfig();
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a-topic': { topicDurableLogMaxEntries: 90 },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a-topic"].topicDurableLogMaxEntries']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.equal(bus.getTopicDurableLogMaxEntriesPerTopic('a-topic'), 50);
});
