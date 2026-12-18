import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot, BusMessage } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: retained-snapshot freshness
 * bound (EB-661). `TopicRuleConfig.retainedTtlMs` round-trips the
 * `setTopicRetainedTtl` rule through export / apply / drift, so a
 * restore never silently drops the bound and starts serving stale
 * retained snapshots forever. `0` is a real rule
 * (store-then-immediately-expire), distinct from absence.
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

function controllableClock(startMs = 1_000) {
  const clock = { nowMs: startMs, now: () => clock.nowMs };
  return clock;
}

test('exportBusConfig includes retainedTtlMs, including a real 0', () => {
  const bus = new EventBus();
  bus.setTopicRetainedTtl('sensors.**', 5_000);
  bus.setTopicRetainedTtl('sensors.dead', 0);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['sensors.**'], { retainedTtlMs: 5_000 });
  assert.deepEqual(snap.topicRules['sensors.dead'], { retainedTtlMs: 0 });
  // JSON round-trip keeps 0 (it is not dropped as falsy).
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('export reads the registered pattern rule, not a match-resolved value', () => {
  const bus = new EventBus();
  bus.setTopicRetainedTtl('sensors.**', 5_000);
  const snap = bus.exportBusConfig();
  // Only the pattern as registered appears; no concrete topic rule is
  // invented from match resolution.
  assert.deepEqual(Object.keys(snap.topicRules), ['sensors.**']);
});

test('applyConfig restores the bound and the retained snapshot really expires', () => {
  const source = new EventBus();
  source.setTopicRetained('t', true);
  source.setTopicRetainedTtl('t', 100);
  const snap = source.exportBusConfig();

  const clock = controllableClock(1_000);
  const bus = new EventBus({ now: clock.now });
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, [
    'topicRules["t"].retained',
    'topicRules["t"].retainedTtlMs',
  ]);
  assert.equal(bus.getTopicRetainedTtl('t'), 100);
  bus.publish('t', { v: 1 }, { retain: true });
  const fresh: BusMessage[] = [];
  bus.subscribe('t', (m) => fresh.push(m));
  assert.equal(fresh.length, 1);

  clock.nowMs = 1_100; // exactly at the restored bound: expired
  const stale: BusMessage[] = [];
  bus.subscribe('t', (m) => stale.push(m));
  assert.equal(stale.length, 0);
});

test('a restored 0 bound stores-then-immediately-expires', () => {
  const bus = new EventBus();
  bus.applyConfig(snapshotWith({ t: { retained: true, retainedTtlMs: 0 } }));
  assert.equal(bus.getTopicRetainedTtl('t'), 0);
  bus.publish('t', { v: 1 }, { retain: true });
  const seen: BusMessage[] = [];
  bus.subscribe('t', (m) => seen.push(m));
  assert.equal(seen.length, 0);
});

test('applyConfig clears a bound absent from the snapshot', () => {
  const clock = controllableClock(1_000);
  const bus = new EventBus({ now: clock.now });
  bus.setTopicRetained('t', true);
  bus.setTopicRetainedTtl('t', 100);
  const result = bus.applyConfig(snapshotWith({ t: { retained: true } }));
  assert.deepEqual(result.applied, ['topicRules["t"].retainedTtlMs']);
  assert.equal(bus.getTopicRetainedTtl('t'), undefined);
  // Cleared for real: a retained snapshot now outlives the old bound.
  bus.publish('t', { v: 1 }, { retain: true });
  clock.nowMs = 999_999;
  const seen: BusMessage[] = [];
  bus.subscribe('t', (m) => seen.push(m));
  assert.equal(seen.length, 1);
});

test('dryRun reports the bound change without mutating', () => {
  const bus = new EventBus();
  bus.setTopicRetainedTtl('t', 100);
  const result = bus.applyConfig(snapshotWith({ t: { retainedTtlMs: 0 } }), {
    dryRun: true,
  });
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["t"].retainedTtlMs',
      kind: 'topicRule',
      before: 100,
      after: 0,
    },
  ]);
  assert.equal(bus.getTopicRetainedTtl('t'), 100);
});

test('detectConfigDrift reports bound changes and removals', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith({ a: { retainedTtlMs: 100 }, b: { retainedTtlMs: 200 } }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicRetainedTtl('a', 300);
  bus.clearTopicRetainedTtl('b');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].retainedTtlMs');
  assert.equal(drift[0].expected, 100);
  assert.equal(drift[0].actual, 300);
  assert.equal(drift[1].path, 'topicRules["b"].retainedTtlMs');
  assert.equal(drift[1].expected, 200);
  assert.equal(drift[1].actual, undefined);
});

test('snapshots with illegal retainedTtlMs are rejected before mutating', () => {
  const bus = new EventBus();
  bus.setTopicRetainedTtl('t', 100);
  assert.throws(
    () => bus.applyConfig(snapshotWith({ t: { retainedTtlMs: -1 } })),
    RangeError,
  );
  for (const value of [Number.NaN, Number.POSITIVE_INFINITY, '100', null]) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            t: { retainedTtlMs: value } as BusConfigSnapshot['topicRules'][string],
          }),
        ),
      TypeError,
      `retainedTtlMs=${String(value)}`,
    );
  }
  assert.equal(bus.getTopicRetainedTtl('t'), 100);
});

test('an old snapshot without retainedTtlMs still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].retained'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('retained and retainedTtlMs coexist on one pattern and re-apply is a no-op', () => {
  const bus = new EventBus();
  bus.setTopicRetained('market.**', true);
  bus.setTopicRetainedTtl('market.**', 2_500);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['market.**'], {
    retained: true,
    retainedTtlMs: 2_500,
  });

  const restored = new EventBus();
  restored.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(restored.exportBusConfig().topicRules, snap.topicRules);
  assert.deepEqual(restored.applyConfig(restored.exportBusConfig()).applied, []);
});

test('a mid-apply failure rolls the bound back to the old TTL', () => {
  const bus = new EventBus();
  bus.setTopicRetainedTtl('a.**', 100);
  const before = bus.exportBusConfig();
  // 'a.**' sorts before 'z-broken.**', so the bound change applies
  // first; the broken TTL then fails at its setter and the rollback
  // must restore the original bound.
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { retainedTtlMs: 300 },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a.**"].retainedTtlMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.equal(bus.getTopicRetainedTtl('a.x'), 100);
  assert.deepEqual(bus.exportBusConfig().topicRules['a.**'], { retainedTtlMs: 100 });
});
