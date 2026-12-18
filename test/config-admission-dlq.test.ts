import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { AdmissionDlqRecord, BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: topic admission dead-letter
 * rules (EB-659). `TopicRuleConfig.admissionDlq` round-trips the
 * `setTopicDeadLetterTopic` `{ dlqTopic, retentionMs? }` routing
 * through export / apply / drift, alongside the other per-topic rule
 * tables — so a restore never silently drops where rejection
 * diagnostics land.
 */

/** Yields until the bus's scheduled microtask flush has run. */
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

/** Subscribes to the DLQ topic and collects the record payloads. */
function collectDlq(bus: EventBus, dlqTopic: string): AdmissionDlqRecord[] {
  const records: AdmissionDlqRecord[] = [];
  bus.subscribe(dlqTopic, (msg) => {
    records.push(msg.payload as AdmissionDlqRecord);
  });
  return records;
}

test('exportBusConfig includes admission DLQ rules with retention', () => {
  const bus = new EventBus();
  bus.setTopicDeadLetterTopic('orders.**', 'dlq.orders', { retentionMs: 60_000 });
  bus.setTopicTtl('orders.**', 30_000);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['orders.**'], {
    ttlMs: 30_000,
    admissionDlq: { dlqTopic: 'dlq.orders', retentionMs: 60_000 },
  });
  // JSON-safe round-trip keeps the rule.
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('export omits retentionMs when the rule has none', () => {
  const bus = new EventBus();
  bus.setTopicDeadLetterTopic('orders', 'dlq.orders');
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['orders'], {
    admissionDlq: { dlqTopic: 'dlq.orders' },
  });
  assert.ok(!('retentionMs' in (snap.topicRules['orders'].admissionDlq ?? {})));
});

test('applyConfig restores an admission DLQ rule and rejections land there', async () => {
  const source = new EventBus();
  source.setTopicDeadLetterTopic('orders', 'dlq.orders', { retentionMs: 5_000 });
  const snap = source.exportBusConfig();

  const bus = new EventBus();
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["orders"].admissionDlq']);
  assert.deepEqual(bus.exportBusConfig().topicRules['orders'].admissionDlq, {
    dlqTopic: 'dlq.orders',
    retentionMs: 5_000,
  });
  // The restored rule is live: a schema rejection emits a DLQ record.
  const records = collectDlq(bus, 'dlq.orders');
  bus.setTopicSchema('orders', (p) => typeof p === 'object' && p !== null);
  assert.equal(bus.publish('orders', 'bad'), 0);
  await flush();
  assert.equal(records.length, 1);
  assert.equal(records[0].originalTopic, 'orders');
  assert.equal(records[0].reason, 'schema');
});

test('applyConfig clears an admission DLQ rule absent from the snapshot', async () => {
  const bus = new EventBus();
  bus.setTopicDeadLetterTopic('orders', 'dlq.orders');
  bus.setTopicTtl('orders', 1000);
  const result = bus.applyConfig(snapshotWith({ orders: { ttlMs: 1000 } }));
  assert.deepEqual(result.applied, ['topicRules["orders"].admissionDlq']);
  assert.deepEqual(bus.exportBusConfig().topicRules, { orders: { ttlMs: 1000 } });
  // Cleared for real: a rejection now emits no DLQ record.
  const records = collectDlq(bus, 'dlq.orders');
  bus.setTopicSchema('orders', (p) => typeof p === 'object' && p !== null);
  assert.equal(bus.publish('orders', 'bad'), 0);
  await flush();
  assert.deepEqual(records, []);
});

test('dryRun reports the admissionDlq change without mutating', () => {
  const bus = new EventBus();
  bus.setTopicDeadLetterTopic('orders', 'dlq.old');
  const result = bus.applyConfig(
    snapshotWith({ orders: { admissionDlq: { dlqTopic: 'dlq.new', retentionMs: 1000 } } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["orders"].admissionDlq',
      kind: 'topicRule',
      before: { dlqTopic: 'dlq.old' },
      after: { dlqTopic: 'dlq.new', retentionMs: 1000 },
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules['orders'].admissionDlq, {
    dlqTopic: 'dlq.old',
  });
});

test('detectConfigDrift reports dlqTopic and retentionMs changes', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith({ orders: { admissionDlq: { dlqTopic: 'dlq.orders', retentionMs: 1000 } } }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicDeadLetterTopic('orders', 'dlq.other', { retentionMs: 2000 });
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 1);
  assert.equal(drift[0].path, 'topicRules["orders"].admissionDlq');
  assert.deepEqual(drift[0].expected, { dlqTopic: 'dlq.orders', retentionMs: 1000 });
  assert.deepEqual(drift[0].actual, { dlqTopic: 'dlq.other', retentionMs: 2000 });

  // Clearing the rule imperatively is drift too.
  bus.clearTopicDeadLetterTopic('orders');
  const afterClear = bus.detectConfigDrift();
  assert.equal(afterClear.length, 1);
  assert.deepEqual(afterClear[0].expected, { dlqTopic: 'dlq.orders', retentionMs: 1000 });
  assert.equal(afterClear[0].actual, undefined);
});

test('snapshots with an illegal admissionDlq are rejected before mutating', () => {
  const bus = new EventBus();
  bus.setTopicDeadLetterTopic('orders', 'dlq.orders');
  const illegal: unknown[] = [
    { admissionDlq: { dlqTopic: '' } },
    { admissionDlq: { dlqTopic: 42 } },
    { admissionDlq: {} },
    { admissionDlq: 'dlq.orders' },
    { admissionDlq: { dlqTopic: 'dlq.x', retentionMs: 0 } },
    { admissionDlq: { dlqTopic: 'dlq.x', retentionMs: -5 } },
    { admissionDlq: { dlqTopic: 'dlq.x', retentionMs: Number.NaN } },
    { admissionDlq: { dlqTopic: 'dlq.x', retentionMs: '1000' } },
  ];
  for (const rule of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({ orders: rule as BusConfigSnapshot['topicRules'][string] }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
    );
  }
  // Nothing mutated by any rejected snapshot.
  assert.deepEqual(bus.exportBusConfig().topicRules['orders'].admissionDlq, {
    dlqTopic: 'dlq.orders',
  });
});

test('an old snapshot without admissionDlq keys still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { ttlMs: 5000, partitions: 2 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].ttlMs'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5000, partitions: 2 },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('pattern and exact-topic admission DLQ rules coexist in a snapshot', () => {
  const bus = new EventBus();
  bus.setTopicDeadLetterTopic('market.**', 'dlq.market');
  bus.setTopicDeadLetterTopic('market.btc', 'dlq.btc', { retentionMs: 10_000 });
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['market.**'].admissionDlq, { dlqTopic: 'dlq.market' });
  assert.deepEqual(snap.topicRules['market.btc'].admissionDlq, {
    dlqTopic: 'dlq.btc',
    retentionMs: 10_000,
  });

  const restored = new EventBus();
  restored.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(restored.exportBusConfig().topicRules, snap.topicRules);
  // Re-applying the export is a no-op.
  assert.deepEqual(restored.applyConfig(restored.exportBusConfig()).applied, []);
});

test('a mid-apply failure rolls the admission DLQ rule back', () => {
  const bus = new EventBus();
  bus.setTopicDeadLetterTopic('a.**', 'dlq.a', { retentionMs: 1000 });
  const before = bus.exportBusConfig();
  // 'a.**' sorts before 'z-broken.**', so the admissionDlq change
  // applies first; the broken TTL then fails at its setter and the
  // rollback must restore the original DLQ rule.
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { admissionDlq: { dlqTopic: 'dlq.changed' } },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a.**"].admissionDlq']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules['a.**'].admissionDlq, {
    dlqTopic: 'dlq.a',
    retentionMs: 1000,
  });
});
