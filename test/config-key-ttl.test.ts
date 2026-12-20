import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-key TTL rule (EB-673).
 * `TopicRuleConfig.keyTtlMs` round-trips the `setTopicKeyTtl`
 * cold-key eviction bound through export / apply / drift, so a
 * restore never silently drops it and lets cold keys live forever
 * in a keyed-compacted durable log. Only the bound travels — never
 * evicted keys or tombstones. Applying a rule onto a bus without a
 * durable log with keyed compaction fails closed (the setter
 * throws, the apply rolls back) instead of silently skipping it.
 */

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));
const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-config-keyttl-'));

function controllableClock(startMs = 1_000) {
  const clock = { nowMs: startMs, now: () => clock.nowMs };
  return clock;
}

function compactingBus(clock?: { now: () => number }) {
  return new EventBus({
    ...(clock === undefined ? {} : { now: clock.now }),
    durableLogDir: freshDir(),
    durableLogKeyCompaction: true,
    durableLogMaxEntriesPerTopic: 2,
  });
}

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

test('exportBusConfig includes keyTtlMs for exact and pattern rules', () => {
  const bus = compactingBus();
  bus.setTopicKeyTtl('state.hot', 100_000);
  bus.setTopicKeyTtl('state.*', 60_000);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['state.hot'], { keyTtlMs: 100_000 });
  assert.deepEqual(snap.topicRules['state.*'], { keyTtlMs: 60_000 });
  // Only the patterns as registered appear; no concrete topic rule is
  // invented from match resolution, and JSON round-trips exactly.
  assert.deepEqual(Object.keys(snap.topicRules), ['state.*', 'state.hot']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the rule and cold keys really evict', async () => {
  const source = compactingBus();
  source.setTopicKeyTtl('state.*', 100);
  const snap = source.exportBusConfig();

  const clock = controllableClock(1000);
  const bus = compactingBus(clock);
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["state.*"].keyTtlMs']);
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);

  bus.publish('state.cold', 'c1', { key: 'C' });
  await flush();
  clock.nowMs = 2000;
  for (const p of ['f1', 'f2', 'f3', 'f4']) bus.publish('state.cold', p);
  await flush();
  assert.equal(bus.getStats().durableLog?.keyTtlEvicted, 1);
});

test('applyConfig clearing the last rule really stops eviction', async () => {
  const clock = controllableClock(1000);
  const bus = compactingBus(clock);
  bus.setTopicKeyTtl('state', 100);
  bus.publish('state', 'a1', { key: 'A' });
  await flush();

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["state"].keyTtlMs']);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});

  // The cleared bound must not linger in the log: past the old TTL,
  // a compact evicts nothing for key TTL.
  clock.nowMs = 2000;
  for (const p of ['f1', 'f2', 'f3', 'f4']) bus.publish('state', p);
  await flush();
  assert.equal(bus.getStats().durableLog?.keyTtlEvicted, 0);
});

test('applying onto a bus without keyed compaction fails closed and rolls back', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  const target = snapshotWith({
    'a.**': { ttlMs: 5_000 },
    'z.**': { keyTtlMs: 60_000 },
  });
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z.**"].keyTtlMs');
      assert.match(err.message, /durableLogKeyCompaction/);
      // The earlier ttlMs change applied, then rolled back.
      assert.deepEqual(err.applied, ['topicRules["a.**"].ttlMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
});

test('applying onto a bus without a durable log fails closed', () => {
  const bus = new EventBus();
  assert.throws(
    () => bus.applyConfig(snapshotWith({ t: { keyTtlMs: 1_000 } })),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["t"].keyTtlMs');
      assert.match(err.message, /durableLogDir/);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
});

test('dryRun reports the rule change without mutating', () => {
  const bus = compactingBus();
  bus.setTopicKeyTtl('t', 1_000);
  const result = bus.applyConfig(snapshotWith({ t: { keyTtlMs: 2_000 } }), {
    dryRun: true,
  });
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["t"].keyTtlMs',
      kind: 'topicRule',
      before: 1_000,
      after: 2_000,
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, { t: { keyTtlMs: 1_000 } });
});

test('detectConfigDrift reports rule changes and removals', () => {
  const bus = compactingBus();
  bus.applyConfig(
    snapshotWith({ a: { keyTtlMs: 1_000 }, b: { keyTtlMs: 2_000 } }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicKeyTtl('a', 500);
  bus.clearTopicKeyTtl('b');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].keyTtlMs');
  assert.equal(drift[0].expected, 1_000);
  assert.equal(drift[0].actual, 500);
  assert.equal(drift[1].path, 'topicRules["b"].keyTtlMs');
  assert.equal(drift[1].expected, 2_000);
  assert.equal(drift[1].actual, undefined);
});

test('snapshots with illegal keyTtlMs values are rejected without mutating', () => {
  const bus = compactingBus();
  bus.setTopicKeyTtl('t', 1_000);
  for (const value of [0, -1, NaN, Infinity, '1000', null]) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({ t: { keyTtlMs: value as number } }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      String(value),
    );
  }
  assert.deepEqual(bus.exportBusConfig().topicRules, { t: { keyTtlMs: 1_000 } });
});

test('an old snapshot without keyTtlMs still applies cleanly', () => {
  const bus = compactingBus();
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].retained'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('a mid-apply failure rolls the rule back to the old bound', () => {
  const bus = compactingBus();
  bus.setTopicKeyTtl('a.**', 1_000);
  const before = bus.exportBusConfig();
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { keyTtlMs: 9_000 },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a.**"].keyTtlMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules['a.**'], { keyTtlMs: 1_000 });
});
