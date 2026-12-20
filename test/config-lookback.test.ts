import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: in-memory lookback
 * retention rule (EB-671). `TopicRuleConfig.lookback` round-trips
 * the `setTopicLookback` ring-buffer bounds through export /
 * apply / drift, so a restore never silently drops the bounds and
 * leaves late-joining subscribers without their recent-history
 * replay. Only the bounds travel in a snapshot — never the
 * buffered messages themselves.
 */

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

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

test('exportBusConfig includes lookback bounds for exact and pattern rules', () => {
  const bus = new EventBus();
  bus.setTopicLookback('market.btc', { lookbackCount: 5, lookbackMs: 60_000 });
  bus.setTopicLookback('market.*', { lookbackMs: 30_000 });
  bus.setTopicLookback('alerts', { lookbackCount: 3 });
  const snap = bus.exportBusConfig();
  // Only the bounds actually set are written out.
  assert.deepEqual(snap.topicRules['market.btc'], {
    lookback: { lookbackCount: 5, lookbackMs: 60_000 },
  });
  assert.deepEqual(snap.topicRules['market.*'], { lookback: { lookbackMs: 30_000 } });
  assert.deepEqual(snap.topicRules['alerts'], { lookback: { lookbackCount: 3 } });
  // Only the patterns as registered appear; no concrete topic rule is
  // invented from match resolution, and JSON round-trips exactly.
  assert.deepEqual(Object.keys(snap.topicRules), ['alerts', 'market.*', 'market.btc']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the rule and a late joiner really replays', async () => {
  const source = new EventBus();
  source.setTopicLookback('market.*', { lookbackCount: 2, lookbackMs: 60_000 });
  const snap = source.exportBusConfig();

  const bus = new EventBus();
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["market.*"].lookback']);
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);

  bus.publish('market.btc', 'a');
  bus.publish('market.btc', 'b');
  bus.publish('market.btc', 'c');
  const received: unknown[] = [];
  bus.subscribe('market.btc', (m) => received.push(m.payload));
  await flush();
  await flush();
  // The restored count bound kept only the most recent two.
  assert.deepEqual(received, ['b', 'c']);
});

test('applyConfig clears a rule absent from the snapshot and drops the buffer', async () => {
  const bus = new EventBus();
  bus.setTopicLookback('t', { lookbackCount: 10 });
  bus.publish('t', 'x');
  assert.equal(bus.getStats().lookbackBuffers.messages, 1);
  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["t"].lookback']);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.deepEqual(bus.getStats().lookbackBuffers, { rules: 0, topics: 0, messages: 0 });
  // Cleared for real: a late joiner gets no replay.
  const received: unknown[] = [];
  bus.subscribe('t', (m) => received.push(m.payload));
  await flush();
  await flush();
  assert.deepEqual(received, []);
});

test('applyConfig shrinking the count bound trims the live buffer at once', async () => {
  const bus = new EventBus();
  bus.setTopicLookback('t', { lookbackCount: 5 });
  for (let i = 1; i <= 5; i++) bus.publish('t', i);
  const result = bus.applyConfig(snapshotWith({ t: { lookback: { lookbackCount: 2 } } }));
  assert.deepEqual(result.applied, ['topicRules["t"].lookback']);
  const received: unknown[] = [];
  bus.subscribe('t', (m) => received.push(m.payload));
  await flush();
  await flush();
  assert.deepEqual(received, [4, 5]);
});

test('dryRun reports the rule change without mutating', () => {
  const bus = new EventBus();
  bus.setTopicLookback('t', { lookbackCount: 5 });
  const result = bus.applyConfig(
    snapshotWith({ t: { lookback: { lookbackCount: 5, lookbackMs: 1_000 } } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["t"].lookback',
      kind: 'topicRule',
      before: { lookbackCount: 5 },
      after: { lookbackCount: 5, lookbackMs: 1_000 },
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { lookback: { lookbackCount: 5 } },
  });
});

test('detectConfigDrift reports rule changes and removals', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith({
      a: { lookback: { lookbackCount: 5 } },
      b: { lookback: { lookbackMs: 1_000 } },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicLookback('a', { lookbackCount: 2 });
  bus.clearTopicLookback('b');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].lookback');
  assert.deepEqual(drift[0].expected, { lookbackCount: 5 });
  assert.deepEqual(drift[0].actual, { lookbackCount: 2 });
  assert.equal(drift[1].path, 'topicRules["b"].lookback');
  assert.deepEqual(drift[1].expected, { lookbackMs: 1_000 });
  assert.equal(drift[1].actual, undefined);
});

test('snapshots with illegal lookback bounds are rejected without mutating', () => {
  const bus = new EventBus();
  bus.setTopicLookback('t', { lookbackCount: 5 });
  const bad = (value: unknown) =>
    snapshotWith({ t: { lookback: value as { lookbackCount: number } } });
  // Mirrors validateLookbackOptions: at least one bound, count a
  // positive integer, ms a positive finite number.
  for (const value of [
    {},
    { lookbackCount: 0 },
    { lookbackCount: -1 },
    { lookbackCount: 1.5 },
    { lookbackCount: '3' },
    { lookbackMs: 0 },
    { lookbackMs: -5 },
    { lookbackMs: NaN },
    { lookbackMs: Infinity },
    'lookbackCount=5',
    42,
  ]) {
    assert.throws(
      () => bus.applyConfig(bad(value)),
      (err) => err instanceof TypeError || err instanceof RangeError,
      JSON.stringify(value),
    );
  }
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { lookback: { lookbackCount: 5 } },
  });
});

test('an old snapshot without lookback still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].retained'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('a mid-apply failure rolls the rule back to the old bounds', async () => {
  const bus = new EventBus();
  bus.setTopicLookback('a.**', { lookbackCount: 1 });
  const before = bus.exportBusConfig();
  // 'a.**' sorts before 'z-broken.**', so the lookback change
  // applies first; the broken TTL then fails at its setter and the
  // rollback must restore the original bound.
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { lookback: { lookbackCount: 10 } },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a.**"].lookback']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules['a.**'], {
    lookback: { lookbackCount: 1 },
  });
  // Restored for real: the count bound is 1 again, so a late joiner
  // replays only the most recent message.
  bus.publish('a.x', 1);
  bus.publish('a.x', 2);
  const received: unknown[] = [];
  bus.subscribe('a.x', (m) => received.push(m.payload));
  await flush();
  await flush();
  assert.deepEqual(received, [2]);
});
