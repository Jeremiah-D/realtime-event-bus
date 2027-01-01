import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-topic durable-log
 * publish-dedup journal override (EB-734).
 * `TopicRuleConfig.topicDurableLogPublishDedupMaxEntries`
 * round-trips the `setTopicDurableLogPublishDedupMaxEntries` pin
 * through export / apply / drift, so restoring a bus never silently unpins every
 * per-topic journal bound back onto the live global bound. Only
 * the bound travels — never the already-trimmed claims, and the
 * bus-wide journal bound itself is not snapshotted. Applying an
 * override onto a bus without a durable log fails closed (the
 * setter throws, the apply rolls back) instead of silently
 * skipping it.
 */

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-config-topic-dedup-maxentries-'));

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

test('exportBusConfig includes topicDurableLogPublishDedupMaxEntries per concrete topic', () => {
  const bus = durableBus();
  bus.setTopicDurableLogPublishDedupMaxEntries('orders.eu', 50);
  bus.setTopicDurableLogPublishDedupMaxEntries('audit', 5_000);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['orders.eu'], { topicDurableLogPublishDedupMaxEntries: 50 });
  assert.deepEqual(snap.topicRules['audit'], { topicDurableLogPublishDedupMaxEntries: 5_000 });
  // Only the topics as registered appear, and JSON round-trips exactly.
  assert.deepEqual(Object.keys(snap.topicRules), ['audit', 'orders.eu']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the pin and it survives later global moves', () => {
  const source = durableBus();
  source.setTopicDurableLogPublishDedupMaxEntries('orders', 50);
  const snap = source.exportBusConfig();

  const bus = durableBus();
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["orders"].topicDurableLogPublishDedupMaxEntries']);
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('orders'), 50);

  // The restored override is a pin, not a copy of the global value:
  // moving the global bound afterwards must not move the topic.
  bus.setDurableLogPublishDedupMaxEntries(2_000);
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('orders'), 50);
  assert.deepEqual(bus.listTopicDurableLogPublishDedupMaxEntries(), [
    { topic: 'orders', publishDedupMaxEntries: 50 },
  ]);
});

test('detectConfigDrift reports override changes and removals', () => {
  const bus = durableBus();
  bus.applyConfig(
    snapshotWith({
      a: { topicDurableLogPublishDedupMaxEntries: 50 },
      b: { topicDurableLogPublishDedupMaxEntries: 60 },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicDurableLogPublishDedupMaxEntries('a', 40);
  bus.setTopicDurableLogPublishDedupMaxEntries('b', undefined);
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].topicDurableLogPublishDedupMaxEntries');
  assert.equal(drift[0].expected, 50);
  assert.equal(drift[0].actual, 40);
  assert.equal(drift[1].path, 'topicRules["b"].topicDurableLogPublishDedupMaxEntries');
  assert.equal(drift[1].expected, 60);
  assert.equal(drift[1].actual, undefined);
});

test('applying onto a bus without a durable log fails closed and rolls back', () => {
  const bus = new EventBus();
  const target = snapshotWith({
    'a.**': { ttlMs: 5_000 },
    'z-topic': { topicDurableLogPublishDedupMaxEntries: 50 },
  });
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-topic"].topicDurableLogPublishDedupMaxEntries');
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
  const bus = durableBus();
  bus.setTopicDurableLogPublishDedupMaxEntries('orders', 50);

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["orders"].topicDurableLogPublishDedupMaxEntries']);
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.deepEqual(bus.listTopicDurableLogPublishDedupMaxEntries(), []);
});

test('snapshots with illegal topicDurableLogPublishDedupMaxEntries values are rejected without mutating', () => {
  const bus = durableBus();
  bus.setTopicDurableLogPublishDedupMaxEntries('orders', 50);
  const illegal: unknown[] = [null, '50', true, {}, [], 0, -1, 1.5, NaN, Infinity];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            orders: { topicDurableLogPublishDedupMaxEntries: value as number },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      String(value),
    );
  }
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('orders'), 50);
});

test('dryRun reports the override change without mutating', () => {
  const bus = durableBus();
  bus.setTopicDurableLogPublishDedupMaxEntries('orders', 50);
  const result = bus.applyConfig(
    snapshotWith({ orders: { topicDurableLogPublishDedupMaxEntries: 75 } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["orders"].topicDurableLogPublishDedupMaxEntries',
      kind: 'topicRule',
      before: 50,
      after: 75,
    },
  ]);
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('orders'), 50);
});

test('an old snapshot without topicDurableLogPublishDedupMaxEntries clears the live override', () => {
  const bus = durableBus();
  bus.setTopicDurableLogPublishDedupMaxEntries('orders', 50);
  // A pre-EB-734 snapshot carries no such field: applying it is a
  // desired state with no pin, so the live override clears rather
  // than surviving silently.
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["orders"].topicDurableLogPublishDedupMaxEntries'));
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('a mid-apply failure rolls the override back to the old pin', () => {
  const bus = durableBus();
  bus.setTopicDurableLogPublishDedupMaxEntries('a-topic', 50);
  const before = bus.exportBusConfig();
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a-topic': { topicDurableLogPublishDedupMaxEntries: 90 },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a-topic"].topicDurableLogPublishDedupMaxEntries']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.equal(bus.getTopicDurableLogPublishDedupMaxEntries('a-topic'), 50);
});
