import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-topic durable-log
 * segment-rotation trigger override (EB-737).
 * `TopicRuleConfig.topicDurableLogSegmentRotation` round-trips the
 * `setTopicDurableLogSegmentRotation` triggers through export /
 * apply / drift, so restoring a bus never silently unpins a hot
 * topic's small-segment (or a cold topic's large-segment) sealing
 * back onto the live global triggers. Only the triggers travel —
 * never the sealed-segment list or segment-chain state, and the
 * bus-wide triggers themselves are not snapshotted. A trigger
 * absent from a present override stays absent on apply rather
 * than being inherited from the target bus's global triggers (the
 * setter is patch-merge, so apply installs exactly). Applying an
 * override onto a bus without a durable log fails closed (the
 * setter throws, the apply rolls back) instead of silently
 * skipping it.
 */

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-config-topic-segment-rotation-'));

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

test('exportBusConfig includes topicDurableLogSegmentRotation per topic, single trigger written alone', () => {
  const bus = durableBus();
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100, maxSegmentAgeMs: 60_000 });
  bus.setTopicDurableLogSegmentRotation('orders.eu', {
    maxEntriesPerSegment: 5,
    maxSegmentAgeMs: undefined,
  });
  bus.setTopicDurableLogSegmentRotation('audit', {
    maxEntriesPerSegment: undefined,
    maxSegmentAgeMs: 3_600_000,
  });
  const snap = bus.exportBusConfig();
  // Only the trigger actually set is written out — the absent one
  // is never backfilled from the global triggers.
  assert.deepEqual(snap.topicRules['orders.eu'], {
    topicDurableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.deepEqual(snap.topicRules['audit'], {
    topicDurableLogSegmentRotation: { maxSegmentAgeMs: 3_600_000 },
  });
  assert.deepEqual(Object.keys(snap.topicRules), ['audit', 'orders.eu']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
  // The exported triggers are a copy: mutating them cannot rewrite
  // the live override.
  snap.topicRules['orders.eu'].topicDurableLogSegmentRotation!.maxEntriesPerSegment = 999;
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('orders.eu'), {
    maxEntriesPerSegment: 5,
  });
});

test('applyConfig round-trips triggers onto a bus with a durable log', () => {
  const source = durableBus();
  source.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100 });
  source.setTopicDurableLogSegmentRotation('orders', { maxEntriesPerSegment: 5 });
  source.setTopicDurableLogSegmentRotation('audit', {
    maxEntriesPerSegment: 50,
    maxSegmentAgeMs: 10_000,
  });
  const snap = source.exportBusConfig();

  const bus = durableBus();
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100, maxSegmentAgeMs: 60_000 });
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, [
    'topicRules["audit"].topicDurableLogSegmentRotation',
    'topicRules["orders"].topicDurableLogSegmentRotation',
  ]);
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('orders'), {
    maxEntriesPerSegment: 5,
  });
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('audit'), {
    maxEntriesPerSegment: 50,
    maxSegmentAgeMs: 10_000,
  });
  assert.deepEqual(bus.detectConfigDrift(), []);
});

test('apply installs exactly: a dropped trigger is not inherited from the global triggers', () => {
  const bus = durableBus();
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100, maxSegmentAgeMs: 60_000 });
  // Live override carries both triggers; the snapshot carries one.
  bus.setTopicDurableLogSegmentRotation('orders', {
    maxEntriesPerSegment: 5,
    maxSegmentAgeMs: 1_000,
  });
  bus.applyConfig(
    snapshotWith({
      orders: { topicDurableLogSegmentRotation: { maxSegmentAgeMs: 2_000 } },
    }),
  );
  // Neither the old entry budget nor the global one survives.
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('orders'), {
    maxSegmentAgeMs: 2_000,
  });

  // And the reverse direction: age-only live, entry-only snapshot,
  // on a bus whose global triggers carry an age budget.
  bus.applyConfig(
    snapshotWith({
      orders: { topicDurableLogSegmentRotation: { maxEntriesPerSegment: 7 } },
    }),
  );
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('orders'), {
    maxEntriesPerSegment: 7,
  });
});

test('applying onto a bus with no global rotation enables it with the snapshot triggers', () => {
  const bus = durableBus();
  assert.equal(bus.getDurableLogSegmentRotation(), undefined);
  const result = bus.applyConfig(
    snapshotWith({
      orders: { topicDurableLogSegmentRotation: { maxEntriesPerSegment: 5 } },
    }),
  );
  assert.deepEqual(result.applied, [
    'topicRules["orders"].topicDurableLogSegmentRotation',
  ]);
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('orders'), {
    maxEntriesPerSegment: 5,
  });
  // The setter's EB-566 enable semantics: the installed triggers
  // become the new bus-global triggers.
  assert.deepEqual(bus.getDurableLogSegmentRotation(), { maxEntriesPerSegment: 5 });
});

test('detectConfigDrift reports trigger changes and removals', () => {
  const bus = durableBus();
  bus.applyConfig(
    snapshotWith({
      a: { topicDurableLogSegmentRotation: { maxEntriesPerSegment: 5 } },
      b: {
        topicDurableLogSegmentRotation: {
          maxEntriesPerSegment: 50,
          maxSegmentAgeMs: 10_000,
        },
      },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicDurableLogSegmentRotation('a', { maxEntriesPerSegment: 6 });
  bus.setTopicDurableLogSegmentRotation('b', undefined);
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].topicDurableLogSegmentRotation');
  assert.deepEqual(drift[0].expected, { maxEntriesPerSegment: 5 });
  assert.deepEqual(drift[0].actual, { maxEntriesPerSegment: 6 });
  assert.equal(drift[1].path, 'topicRules["b"].topicDurableLogSegmentRotation');
  assert.deepEqual(drift[1].expected, {
    maxEntriesPerSegment: 50,
    maxSegmentAgeMs: 10_000,
  });
  assert.equal(drift[1].actual, undefined);
});

test('applying onto a bus without a durable log fails closed and rolls back', () => {
  const bus = new EventBus();
  const target = snapshotWith({
    'a.**': { ttlMs: 5_000 },
    'z-topic': {
      topicDurableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    },
  });
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(
        err.failedPath,
        'topicRules["z-topic"].topicDurableLogSegmentRotation',
      );
      assert.match(err.message, /durableLogDir/);
      // The earlier ttlMs change applied, then rolled back.
      assert.deepEqual(err.applied, ['topicRules["a.**"].ttlMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
});

test('applyConfig clearing the override unpins back to the global triggers', () => {
  const bus = durableBus();
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100 });
  bus.setTopicDurableLogSegmentRotation('orders', { maxEntriesPerSegment: 5 });

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, [
    'topicRules["orders"].topicDurableLogSegmentRotation',
  ]);
  assert.equal(bus.getTopicDurableLogSegmentRotation('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.deepEqual(bus.listTopicDurableLogSegmentRotations(), []);
  // The global triggers themselves are untouched by the clear.
  assert.deepEqual(bus.getDurableLogSegmentRotation(), {
    maxEntriesPerSegment: 100,
  });
});

test('snapshots with illegal topicDurableLogSegmentRotation values are rejected without mutating', () => {
  const bus = durableBus();
  bus.setTopicDurableLogSegmentRotation('orders', { maxEntriesPerSegment: 5 });
  const illegal: unknown[] = [
    null,
    'fast',
    5,
    [],
    {},
    { maxEntriesPerSegment: 0 },
    { maxEntriesPerSegment: -1 },
    { maxEntriesPerSegment: 1.5 },
    { maxSegmentAgeMs: 0 },
    { maxSegmentAgeMs: -1_000 },
    { maxSegmentAgeMs: Number.NaN },
    { maxSegmentAgeMs: Number.POSITIVE_INFINITY },
    { maxEntriesPerSegment: '5' },
  ];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            orders: {
              topicDurableLogSegmentRotation: value as {
                maxEntriesPerSegment?: number;
              },
            },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      String(value),
    );
  }
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('orders'), {
    maxEntriesPerSegment: 5,
  });
});

test('dryRun reports the trigger change without mutating', () => {
  const bus = durableBus();
  bus.setTopicDurableLogSegmentRotation('orders', { maxEntriesPerSegment: 5 });
  const result = bus.applyConfig(
    snapshotWith({
      orders: { topicDurableLogSegmentRotation: { maxSegmentAgeMs: 2_000 } },
    }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["orders"].topicDurableLogSegmentRotation',
      kind: 'topicRule',
      before: { maxEntriesPerSegment: 5 },
      after: { maxSegmentAgeMs: 2_000 },
    },
  ]);
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('orders'), {
    maxEntriesPerSegment: 5,
  });
});

test('an old snapshot without topicDurableLogSegmentRotation clears the live override', () => {
  const bus = durableBus();
  bus.setTopicDurableLogSegmentRotation('orders', { maxEntriesPerSegment: 5 });
  // A pre-EB-737 snapshot carries no such field: applying it is a
  // desired state with no pin, so the live override clears rather
  // than surviving silently.
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(
    result.applied.includes('topicRules["orders"].topicDurableLogSegmentRotation'),
  );
  assert.equal(bus.getTopicDurableLogSegmentRotation('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});
