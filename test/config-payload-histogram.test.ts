import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: payload-size histogram rule
 * (EB-674). `TopicRuleConfig.payloadHistogram` round-trips the
 * `setTopicPayloadHistogram` bucket boundaries through export /
 * apply / drift, so a restore never silently drops sampling and
 * cuts off the capacity-planning signal. Only the boundaries
 * travel — never the accumulated counts. A same-value apply is a
 * diff no-op and must not reset live counts.
 */

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

/** A string payload whose sampled size is exactly `n` bytes (`"..."` adds 2). */
const sized = (n: number): string => 'x'.repeat(n - 2);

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

function histogramOf(bus: EventBus, topic: string) {
  return bus.getStats().topics.find((t) => t.topic === topic)?.payloadHistogram;
}

test('exportBusConfig includes payloadHistogram buckets for exact and pattern rules', () => {
  const bus = new EventBus();
  bus.setTopicPayloadHistogram('orders.eu', { buckets: [100, 1000] });
  bus.setTopicPayloadHistogram('orders.*', { buckets: [10, 20, 30] });
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['orders.eu'], {
    payloadHistogram: { buckets: [100, 1000] },
  });
  assert.deepEqual(snap.topicRules['orders.*'], {
    payloadHistogram: { buckets: [10, 20, 30] },
  });
  // Only the patterns as registered appear; no concrete topic rule is
  // invented from match resolution, and JSON round-trips exactly.
  assert.deepEqual(Object.keys(snap.topicRules), ['orders.*', 'orders.eu']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
  // Defensive copy: mutating the exported buckets must not rewrite
  // the live rule (the accumulator aliases the rule's array).
  snap.topicRules['orders.eu'].payloadHistogram!.buckets.push(9999);
  assert.deepEqual(bus.exportBusConfig().topicRules['orders.eu'], {
    payloadHistogram: { buckets: [100, 1000] },
  });
});

test('applyConfig restores the rule and publishes really sample', async () => {
  const source = new EventBus();
  source.setTopicPayloadHistogram('orders.*', { buckets: [10, 20, 30] });
  const snap = source.exportBusConfig();

  const bus = new EventBus();
  bus.subscribe('orders.eu', () => {});
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["orders.*"].payloadHistogram']);
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);

  bus.publish('orders.eu', sized(10));
  bus.publish('orders.eu', sized(25));
  await flush();
  const h = histogramOf(bus, 'orders.eu');
  assert.ok(h !== undefined);
  assert.deepEqual(
    h.buckets.map((b) => [b.le, b.count]),
    [
      [10, 1],
      [20, 1],
      [30, 2],
    ],
  );
  assert.equal(h.count, 2);
  assert.equal(h.sum, 35);
});

test('applyConfig clearing the rule really stops sampling', async () => {
  const bus = new EventBus();
  bus.subscribe('t', () => {});
  bus.setTopicPayloadHistogram('t', { buckets: [10] });
  bus.publish('t', sized(5));
  await flush();
  assert.equal(histogramOf(bus, 't')?.count, 1);

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["t"].payloadHistogram']);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});

  bus.publish('t', sized(5));
  await flush();
  assert.equal(histogramOf(bus, 't'), undefined);
  // The bus-wide aggregate keeps its cumulative history.
  assert.equal(bus.getStats().payloadHistogram?.count, 1);
});

test('applying the same boundaries does not reset live counts', async () => {
  const bus = new EventBus();
  bus.subscribe('t', () => {});
  bus.setTopicPayloadHistogram('t', { buckets: [10, 20] });
  bus.publish('t', sized(5));
  bus.publish('t', sized(15));
  await flush();
  assert.equal(histogramOf(bus, 't')?.count, 2);

  // Diff-driven: identical snapshot is a no-op, so the setter (which
  // would rebuild the accumulator) is never called.
  const result = bus.applyConfig(bus.exportBusConfig());
  assert.deepEqual(result.applied, []);
  bus.publish('t', sized(5));
  await flush();
  const h = histogramOf(bus, 't');
  assert.equal(h?.count, 3);
  assert.deepEqual(
    h?.buckets.map((b) => [b.le, b.count]),
    [
      [10, 2],
      [20, 3],
    ],
  );
});

test('dryRun reports the rule change without mutating', () => {
  const bus = new EventBus();
  bus.setTopicPayloadHistogram('t', { buckets: [10, 20] });
  const result = bus.applyConfig(
    snapshotWith({ t: { payloadHistogram: { buckets: [50] } } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["t"].payloadHistogram',
      kind: 'topicRule',
      before: { buckets: [10, 20] },
      after: { buckets: [50] },
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { payloadHistogram: { buckets: [10, 20] } },
  });
});

test('detectConfigDrift reports rule changes and removals', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith({
      a: { payloadHistogram: { buckets: [10] } },
      b: { payloadHistogram: { buckets: [20, 30] } },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicPayloadHistogram('a', { buckets: [5] });
  bus.clearTopicPayloadHistogram('b');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].payloadHistogram');
  assert.deepEqual(drift[0].expected, { buckets: [10] });
  assert.deepEqual(drift[0].actual, { buckets: [5] });
  assert.equal(drift[1].path, 'topicRules["b"].payloadHistogram');
  assert.deepEqual(drift[1].expected, { buckets: [20, 30] });
  assert.equal(drift[1].actual, undefined);
});

test('snapshots with illegal payloadHistogram values are rejected without mutating', () => {
  const bus = new EventBus();
  bus.setTopicPayloadHistogram('t', { buckets: [10, 20] });
  const illegal: unknown[] = [
    null,
    'buckets',
    [10, 20],
    {},
    { buckets: '10' },
    { buckets: [] },
    { buckets: [0] },
    { buckets: [-1] },
    { buckets: [NaN] },
    { buckets: [Infinity] },
    { buckets: ['10'] },
    { buckets: [20, 10] },
    { buckets: [10, 10] },
  ];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            t: { payloadHistogram: value as { buckets: number[] } },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      JSON.stringify(value),
    );
  }
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { payloadHistogram: { buckets: [10, 20] } },
  });
});

test('an old snapshot without payloadHistogram still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].retained'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('a mid-apply failure rolls the rule back to the old boundaries', () => {
  const bus = new EventBus();
  bus.setTopicPayloadHistogram('a.**', { buckets: [10] });
  const before = bus.exportBusConfig();
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { payloadHistogram: { buckets: [99] } },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a.**"].payloadHistogram']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules['a.**'], {
    payloadHistogram: { buckets: [10] },
  });
});
