import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: topic sampling-rate rules
 * (EB-657). `TopicRuleConfig.sampleRate` round-trips the
 * `setTopicSampleRate` drop rate through export / apply / drift,
 * alongside the other per-topic rule tables.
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

test('exportBusConfig includes topic sampling rules', () => {
  const bus = new EventBus();
  bus.setTopicSampleRate('telemetry.**', 0.25);
  bus.setTopicTtl('telemetry.**', 60_000);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['telemetry.**'], { ttlMs: 60_000, sampleRate: 0.25 });
  // JSON-safe round-trip keeps the rate.
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores a sampling rule onto a fresh bus', () => {
  const source = new EventBus();
  source.setTopicSampleRate('telemetry.**', 1);
  const snap = source.exportBusConfig();

  const bus = new EventBus();
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["telemetry.**"].sampleRate']);
  assert.equal(bus.exportBusConfig().topicRules['telemetry.**'].sampleRate, 1);
  // The restored rule is live: rate 1 drops every non-critical publish.
  assert.equal(bus.publish('telemetry.cpu', { v: 1 }), 0);
});

test('applyConfig modifies an existing sampling rate', () => {
  const bus = new EventBus();
  bus.setTopicSampleRate('m.**', 0.1);
  const result = bus.applyConfig(snapshotWith({ 'm.**': { sampleRate: 0.9 } }));
  assert.deepEqual(result.applied, ['topicRules["m.**"].sampleRate']);
  assert.equal(bus.exportBusConfig().topicRules['m.**'].sampleRate, 0.9);
});

test('applyConfig clears a sampling rule absent from the snapshot', () => {
  const bus = new EventBus();
  bus.setTopicSampleRate('m.**', 0.5);
  bus.setTopicTtl('m.**', 1000);
  const result = bus.applyConfig(snapshotWith({ 'm.**': { ttlMs: 1000 } }));
  assert.deepEqual(result.applied, ['topicRules["m.**"].sampleRate']);
  assert.deepEqual(bus.exportBusConfig().topicRules, { 'm.**': { ttlMs: 1000 } });
});

test('dryRun reports the sampleRate change without mutating', () => {
  const bus = new EventBus();
  bus.setTopicSampleRate('m.**', 0.1);
  const result = bus.applyConfig(snapshotWith({ 'm.**': { sampleRate: 0.2 } }), {
    dryRun: true,
  });
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["m.**"].sampleRate',
      kind: 'topicRule',
      before: 0.1,
      after: 0.2,
    },
  ]);
  assert.equal(bus.exportBusConfig().topicRules['m.**'].sampleRate, 0.1);
});

test('detectConfigDrift reports sampling-rate changes and additions', () => {
  const bus = new EventBus();
  bus.applyConfig(snapshotWith({ 'm.**': { sampleRate: 0.3 } }));
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicSampleRate('m.**', 0.6);
  bus.setTopicSampleRate('other.**', 0.5);
  const drift = bus.detectConfigDrift();
  const byPath = new Map(drift.map((d) => [d.path, d]));
  assert.equal(byPath.get('topicRules["m.**"].sampleRate')?.expected, 0.3);
  assert.equal(byPath.get('topicRules["m.**"].sampleRate')?.actual, 0.6);
  assert.equal(byPath.get('topicRules["other.**"].sampleRate')?.expected, undefined);
  assert.equal(byPath.get('topicRules["other.**"].sampleRate')?.actual, 0.5);

  // Clearing the rule imperatively is drift too.
  bus.clearTopicSampleRate('m.**');
  const afterClear = new Map(bus.detectConfigDrift().map((d) => [d.path, d]));
  assert.equal(afterClear.get('topicRules["m.**"].sampleRate')?.expected, 0.3);
  assert.equal(afterClear.get('topicRules["m.**"].sampleRate')?.actual, undefined);
});

test('snapshots with an illegal sampleRate are rejected before mutating', () => {
  const bus = new EventBus();
  bus.setTopicSampleRate('m.**', 0.4);
  assert.throws(
    () => bus.applyConfig(snapshotWith({ 'm.**': { sampleRate: 1.5 } })),
    RangeError,
  );
  assert.throws(
    () => bus.applyConfig(snapshotWith({ 'm.**': { sampleRate: -0.1 } })),
    RangeError,
  );
  assert.throws(
    () => bus.applyConfig(snapshotWith({ 'm.**': { sampleRate: Number.NaN } })),
    TypeError,
  );
  assert.throws(
    () =>
      bus.applyConfig(
        snapshotWith({ 'm.**': { sampleRate: '0.5' as unknown as number } }),
      ),
    TypeError,
  );
  // Nothing mutated by any rejected snapshot.
  assert.equal(bus.exportBusConfig().topicRules['m.**'].sampleRate, 0.4);
});

test('boundary rates 0 and 1 survive export and apply', () => {
  const bus = new EventBus();
  bus.setTopicSampleRate('keep.**', 0);
  bus.setTopicSampleRate('drop.**', 1);
  const snap = bus.exportBusConfig();
  // 0 is falsy but a real rule — it must export, not vanish.
  assert.equal(snap.topicRules['keep.**'].sampleRate, 0);
  assert.equal(snap.topicRules['drop.**'].sampleRate, 1);

  const restored = new EventBus();
  restored.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(restored.exportBusConfig().topicRules, snap.topicRules);
});

test('an old snapshot without sampleRate keys still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { ttlMs: 5000, partitions: 2 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].ttlMs'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5000, partitions: 2 },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('pattern and exact-topic sampling rules coexist in a snapshot', () => {
  const bus = new EventBus();
  bus.setTopicSampleRate('market.**', 0.2);
  bus.setTopicSampleRate('market.btc', 0.8);
  const snap = bus.exportBusConfig();
  assert.equal(snap.topicRules['market.**'].sampleRate, 0.2);
  assert.equal(snap.topicRules['market.btc'].sampleRate, 0.8);

  const restored = new EventBus();
  restored.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(restored.exportBusConfig().topicRules, snap.topicRules);
  // Re-applying the export is a no-op.
  assert.deepEqual(restored.applyConfig(restored.exportBusConfig()).applied, []);
});

test('a mid-apply failure rolls the sampling rate back', () => {
  const bus = new EventBus();
  bus.setTopicSampleRate('a.**', 0.3);
  const before = bus.exportBusConfig();
  // 'a.**' sorts before 'z-broken.**', so the sampleRate change applies
  // first; the broken TTL then fails at its setter and the rollback
  // must restore the original rate.
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { sampleRate: 0.9 },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a.**"].sampleRate']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.equal(bus.exportBusConfig().topicRules['a.**'].sampleRate, 0.3);
});
