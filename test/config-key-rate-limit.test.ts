import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-key publish rate limit
 * (EB-666). `TopicRuleConfig.keyRateLimit` round-trips the
 * `setKeyRateLimit` rule through export / apply / drift, so a restore
 * never silently drops the hot-key gate. The exported rule carries
 * the burst default already filled in, exactly as stored.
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

test('exportBusConfig includes keyRateLimit with the burst default filled in', () => {
  const bus = new EventBus();
  bus.setKeyRateLimit('orders.**', { messagesPerSec: 2.5 });
  bus.setKeyRateLimit('chat', { messagesPerSec: 10, burst: 3 });
  const snap = bus.exportBusConfig();
  // Burst defaults to ceil(messagesPerSec) at set time; the snapshot
  // exports the stored value, not the caller's omission.
  assert.deepEqual(snap.topicRules['orders.**'], {
    keyRateLimit: { messagesPerSec: 2.5, burst: 3 },
  });
  assert.deepEqual(snap.topicRules['chat'], {
    keyRateLimit: { messagesPerSec: 10, burst: 3 },
  });
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('export reads the registered pattern rule, not a match-resolved value', () => {
  const bus = new EventBus();
  bus.setKeyRateLimit('orders.**', { messagesPerSec: 5, burst: 5 });
  const snap = bus.exportBusConfig();
  assert.deepEqual(Object.keys(snap.topicRules), ['orders.**']);
});

test('applyConfig restores the rule and the hot key is really shed', () => {
  const source = new EventBus();
  source.setKeyRateLimit('orders', { messagesPerSec: 1, burst: 1 });
  const snap = source.exportBusConfig();

  const bus = new EventBus({ now: () => 1_000 });
  bus.subscribe('orders', () => {});
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["orders"].keyRateLimit']);
  assert.equal(bus.publish('orders', 'hot-1', { key: 'hot' }), 1);
  assert.equal(bus.publish('orders', 'hot-2', { key: 'hot' }), 0); // shed
  assert.equal(bus.publish('orders', 'cold-1', { key: 'cold' }), 1); // own bucket
  assert.equal(bus.getStats().keyRateLimited, 1);
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);
  assert.deepEqual(bus.applyConfig(bus.exportBusConfig()).applied, []);
});

test('applyConfig clears a rule absent from the snapshot', () => {
  const bus = new EventBus({ now: () => 1_000 });
  bus.subscribe('orders', () => {});
  bus.setKeyRateLimit('orders', { messagesPerSec: 1, burst: 1 });
  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["orders"].keyRateLimit']);
  // Cleared for real: the same key now publishes back to back.
  assert.equal(bus.publish('orders', 'a', { key: 'hot' }), 1);
  assert.equal(bus.publish('orders', 'b', { key: 'hot' }), 1);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
});

test('dryRun reports the change without mutating', () => {
  const bus = new EventBus();
  bus.setKeyRateLimit('orders', { messagesPerSec: 1, burst: 1 });
  const result = bus.applyConfig(
    snapshotWith({ orders: { keyRateLimit: { messagesPerSec: 5, burst: 5 } } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["orders"].keyRateLimit',
      kind: 'topicRule',
      before: { messagesPerSec: 1, burst: 1 },
      after: { messagesPerSec: 5, burst: 5 },
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    orders: { keyRateLimit: { messagesPerSec: 1, burst: 1 } },
  });
});

test('detectConfigDrift reports additions, changes and removals', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith({
      a: { keyRateLimit: { messagesPerSec: 1, burst: 1 } },
      b: { keyRateLimit: { messagesPerSec: 2, burst: 2 } },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setKeyRateLimit('a', { messagesPerSec: 3, burst: 3 });
  bus.clearKeyRateLimit('b');
  bus.setKeyRateLimit('c', { messagesPerSec: 4, burst: 4 });
  const drift = bus.detectConfigDrift();
  assert.deepEqual(
    drift.map((d) => d.path),
    [
      'topicRules["a"].keyRateLimit',
      'topicRules["b"].keyRateLimit',
      'topicRules["c"].keyRateLimit',
    ],
  );
  assert.deepEqual(drift[0].expected, { messagesPerSec: 1, burst: 1 });
  assert.deepEqual(drift[0].actual, { messagesPerSec: 3, burst: 3 });
  assert.deepEqual(drift[1].expected, { messagesPerSec: 2, burst: 2 });
  assert.equal(drift[1].actual, undefined);
  assert.equal(drift[2].expected, undefined);
  assert.deepEqual(drift[2].actual, { messagesPerSec: 4, burst: 4 });
});

test('snapshots with illegal keyRateLimit are rejected before mutating', () => {
  const bus = new EventBus();
  bus.setKeyRateLimit('orders', { messagesPerSec: 1, burst: 1 });
  for (const rule of [
    { messagesPerSec: 0, burst: 1 },
    { messagesPerSec: 1, burst: -1 },
  ]) {
    assert.throws(
      () => bus.applyConfig(snapshotWith({ orders: { keyRateLimit: rule } })),
      RangeError,
    );
  }
  for (const rule of [
    { messagesPerSec: Number.NaN, burst: 1 },
    { messagesPerSec: 1 },
    { burst: 1 },
    'fast',
    null,
  ]) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            orders: { keyRateLimit: rule } as BusConfigSnapshot['topicRules'][string],
          }),
        ),
      TypeError,
      `keyRateLimit=${JSON.stringify(rule)}`,
    );
  }
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    orders: { keyRateLimit: { messagesPerSec: 1, burst: 1 } },
  });
});

test('keyRateLimit and rateLimit coexist on one pattern', () => {
  const bus = new EventBus();
  bus.setTopicRateLimit('orders.**', 100, { burst: 50 });
  bus.setKeyRateLimit('orders.**', { messagesPerSec: 5, burst: 2 });
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['orders.**'], {
    rateLimit: { messagesPerSec: 100, burst: 50 },
    keyRateLimit: { messagesPerSec: 5, burst: 2 },
  });

  const restored = new EventBus();
  const result = restored.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, [
    'topicRules["orders.**"].rateLimit',
    'topicRules["orders.**"].keyRateLimit',
  ]);
  assert.deepEqual(restored.exportBusConfig().topicRules, snap.topicRules);
});

test('an old snapshot without keyRateLimit still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].retained'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('a mid-apply failure rolls the rule back to the old limit', () => {
  const bus = new EventBus();
  bus.setKeyRateLimit('a.**', { messagesPerSec: 1, burst: 1 });
  const before = bus.exportBusConfig();
  // 'a.**' sorts before 'z-broken.**', so the key-limit change applies
  // first; the broken TTL then fails at its setter and the rollback
  // must restore the original rule.
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { keyRateLimit: { messagesPerSec: 9, burst: 9 } },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a.**"].keyRateLimit']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules['a.**'], {
    keyRateLimit: { messagesPerSec: 1, burst: 1 },
  });
});
