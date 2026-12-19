import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot, WatermarkIdleEvent } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: watermark idle-advancement
 * rule (EB-667). `TopicRuleConfig.watermarkIdleMs` round-trips the
 * `setTopicWatermarkIdle` rule through export / apply / drift, so a
 * restore never silently drops idle advancement and leaves a quiet
 * event-time source stalling downstream windows again.
 */

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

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

test('exportBusConfig includes watermarkIdleMs for exact and pattern rules', () => {
  const bus = new EventBus();
  bus.setTopicWatermarkIdle('orders', 30_000);
  bus.setTopicWatermarkIdle('sensors.**', 5_000);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['orders'], { watermarkIdleMs: 30_000 });
  assert.deepEqual(snap.topicRules['sensors.**'], { watermarkIdleMs: 5_000 });
  // Only the patterns as registered appear; no concrete topic rule is
  // invented from match resolution, and JSON round-trips exactly.
  assert.deepEqual(Object.keys(snap.topicRules), ['orders', 'sensors.**']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the rule and idle advancement really fires', async () => {
  const source = new EventBus();
  source.setTopicWatermarkIdle('orders', 25);
  const snap = source.exportBusConfig();

  const events: WatermarkIdleEvent[] = [];
  const bus = new EventBus({ onWatermarkIdle: (e) => events.push(e) });
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["orders"].watermarkIdleMs']);
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);

  bus.publish('orders', { total: 10 }, { eventTime: 1_000 });
  await sleep(100);
  assert.equal(events.length, 1);
  assert.equal(events[0].topic, 'orders');
  assert.equal(events[0].watermark, 1_000);
});

test('applyConfig clears a rule absent from the snapshot and cancels its timer', async () => {
  const events: WatermarkIdleEvent[] = [];
  const bus = new EventBus({ onWatermarkIdle: (e) => events.push(e) });
  bus.setTopicWatermarkIdle('t', 25);
  bus.publish('t', 'a', { eventTime: 1_000 }); // arms the idle timer
  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["t"].watermarkIdleMs']);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  await sleep(100);
  assert.equal(events.length, 0);
  assert.equal(
    bus.getStats().topics.find((t) => t.topic === 't')?.watermarkIdle,
    undefined,
  );
});

test('dryRun reports the rule change without mutating', () => {
  const bus = new EventBus();
  bus.setTopicWatermarkIdle('t', 100);
  const result = bus.applyConfig(snapshotWith({ t: { watermarkIdleMs: 200 } }), {
    dryRun: true,
  });
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["t"].watermarkIdleMs',
      kind: 'topicRule',
      before: 100,
      after: 200,
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, { t: { watermarkIdleMs: 100 } });
});

test('detectConfigDrift reports rule changes and removals', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith({ a: { watermarkIdleMs: 100 }, b: { watermarkIdleMs: 200 } }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicWatermarkIdle('a', 300);
  bus.clearTopicWatermarkIdle('b');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].watermarkIdleMs');
  assert.equal(drift[0].expected, 100);
  assert.equal(drift[0].actual, 300);
  assert.equal(drift[1].path, 'topicRules["b"].watermarkIdleMs');
  assert.equal(drift[1].expected, 200);
  assert.equal(drift[1].actual, undefined);
});

test('snapshots with illegal watermarkIdleMs are rejected before mutating', () => {
  const bus = new EventBus();
  bus.setTopicWatermarkIdle('t', 100);
  for (const value of [0, -1]) {
    assert.throws(
      () => bus.applyConfig(snapshotWith({ t: { watermarkIdleMs: value } })),
      RangeError,
      `watermarkIdleMs=${value}`,
    );
  }
  for (const value of [Number.NaN, Number.POSITIVE_INFINITY, '100', null]) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            t: { watermarkIdleMs: value } as BusConfigSnapshot['topicRules'][string],
          }),
        ),
      TypeError,
      `watermarkIdleMs=${String(value)}`,
    );
  }
  assert.deepEqual(bus.exportBusConfig().topicRules, { t: { watermarkIdleMs: 100 } });
});

test('an old snapshot without watermarkIdleMs still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].retained'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('watermarkIdleMs coexists with allowedLatenessMs on one pattern', async () => {
  const events: WatermarkIdleEvent[] = [];
  const bus = new EventBus({ onWatermarkIdle: (e) => events.push(e) });
  bus.applyConfig(
    snapshotWith({ 'market.**': { allowedLatenessMs: 100, watermarkIdleMs: 25 } }),
  );
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'market.**': { allowedLatenessMs: 100, watermarkIdleMs: 25 },
  });
  // Both restored rules act together: idle fires, lateness deducted.
  bus.publish('market.eu', 'x', { eventTime: 1_000 });
  await sleep(100);
  assert.equal(events.length, 1);
  assert.equal(events[0].topic, 'market.eu');
  assert.equal(events[0].watermark, 900);
  // Re-applying the live export is a no-op.
  assert.deepEqual(bus.applyConfig(bus.exportBusConfig()).applied, []);
});

test('a mid-apply failure rolls the rule back to the old timeout', () => {
  const bus = new EventBus();
  bus.setTopicWatermarkIdle('a.**', 100);
  const before = bus.exportBusConfig();
  // 'a.**' sorts before 'z-broken.**', so the idle-rule change applies
  // first; the broken TTL then fails at its setter and the rollback
  // must restore the original timeout.
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { watermarkIdleMs: 300 },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a.**"].watermarkIdleMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules['a.**'], { watermarkIdleMs: 100 });
});
