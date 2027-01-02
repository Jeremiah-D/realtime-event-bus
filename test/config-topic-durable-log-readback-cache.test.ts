import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';
import type { RemoteSegmentS3Client } from '../src/storage-s3.ts';

/**
 * Declarative configuration snapshots: per-topic durable-log S3
 * readback-cache bounds override (EB-739).
 * `TopicRuleConfig.topicDurableLogReadbackCache` round-trips the
 * `setTopicDurableLogReadbackCache` bounds through export /
 * apply / drift, so restoring a bus never silently unpins a hot
 * topic's large remote-segment cache (or a cold topic's disabled
 * cache) back onto the live global bounds. Only the merged full
 * bounds pair travels — never the cached-segment list or LRU
 * state, and the bus-wide bounds themselves are not snapshotted.
 * A `0` bound is a real cache-disabled pin and is written out,
 * never omitted. Applying an override onto a bus without a
 * durable log, or with a log but no segment offload, fails
 * closed (the setter throws, the apply rolls back) instead of
 * silently skipping it.
 */

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-config-topic-readback-cache-'));

/** In-memory `RemoteSegmentS3Client`; the cache bounds never touch it here. */
class MemoryS3 implements RemoteSegmentS3Client {
  readonly objects = new Map<string, Uint8Array>();

  putObject(key: string, body: Uint8Array): void {
    this.objects.set(key, Uint8Array.from(body));
  }

  getObject(key: string): Uint8Array | undefined {
    const body = this.objects.get(key);
    return body === undefined ? undefined : Uint8Array.from(body);
  }

  headObject(key: string): boolean {
    return this.objects.has(key);
  }

  listObjects(prefix: string): string[] {
    return [...this.objects.keys()].filter((k) => k.startsWith(prefix)).sort();
  }

  deleteObject(key: string): void {
    this.objects.delete(key);
  }
}

function offloadBus(
  global: { readbackCacheMaxSegments: number; readbackCacheMaxBytes: number } = {
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: 65_536,
  },
) {
  return new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3: new MemoryS3(), retainLocalSegments: 0, ...global },
  });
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

test('exportBusConfig includes topicDurableLogReadbackCache per topic, 0 bounds written out', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogReadbackCache('hot', {
    readbackCacheMaxSegments: 64,
    readbackCacheMaxBytes: 1_000_000,
  });
  bus.setTopicDurableLogReadbackCache('cold', {
    readbackCacheMaxSegments: 0,
    readbackCacheMaxBytes: 0,
  });
  // A partial patch stores the merged full pair, so export writes
  // both bounds — the byte bound merged from the global bounds at
  // install time, not omitted.
  bus.setTopicDurableLogReadbackCache('orders.eu', { readbackCacheMaxSegments: 4 });
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['hot'], {
    topicDurableLogReadbackCache: {
      readbackCacheMaxSegments: 64,
      readbackCacheMaxBytes: 1_000_000,
    },
  });
  assert.deepEqual(snap.topicRules['cold'], {
    topicDurableLogReadbackCache: {
      readbackCacheMaxSegments: 0,
      readbackCacheMaxBytes: 0,
    },
  });
  assert.deepEqual(snap.topicRules['orders.eu'], {
    topicDurableLogReadbackCache: {
      readbackCacheMaxSegments: 4,
      readbackCacheMaxBytes: 65_536,
    },
  });
  assert.deepEqual(Object.keys(snap.topicRules), ['cold', 'hot', 'orders.eu']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
  // The exported bounds are a copy: mutating them cannot rewrite
  // the live override.
  snap.topicRules['hot'].topicDurableLogReadbackCache!.readbackCacheMaxSegments = 999;
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('hot'), {
    readbackCacheMaxSegments: 64,
    readbackCacheMaxBytes: 1_000_000,
  });
});

test('applyConfig round-trips bounds onto a bus with log and offload, pinned against global moves', () => {
  const source = offloadBus();
  source.setTopicDurableLogReadbackCache('orders', {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4_096,
  });
  source.setTopicDurableLogReadbackCache('cold', {
    readbackCacheMaxSegments: 0,
    readbackCacheMaxBytes: 0,
  });
  const snap = source.exportBusConfig();

  const bus = offloadBus({ readbackCacheMaxSegments: 8, readbackCacheMaxBytes: 8_192 });
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, [
    'topicRules["cold"].topicDurableLogReadbackCache',
    'topicRules["orders"].topicDurableLogReadbackCache',
  ]);
  // Exact install: neither bound is inherited from the target
  // bus's different global bounds.
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('orders'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4_096,
  });
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('cold'), {
    readbackCacheMaxSegments: 0,
    readbackCacheMaxBytes: 0,
  });
  assert.deepEqual(bus.detectConfigDrift(), []);

  // The restored overrides pin their topics: a later global move
  // moves only uncovered topics and is not drift (the global
  // bounds are not snapshotted).
  bus.setDurableLogReadbackCache({ readbackCacheMaxSegments: 32, readbackCacheMaxBytes: 32_768 });
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('orders'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4_096,
  });
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('cold'), {
    readbackCacheMaxSegments: 0,
    readbackCacheMaxBytes: 0,
  });
  assert.deepEqual(bus.detectConfigDrift(), []);
});

test('detectConfigDrift reports bounds changes and removals', () => {
  const bus = offloadBus();
  bus.applyConfig(
    snapshotWith({
      a: {
        topicDurableLogReadbackCache: {
          readbackCacheMaxSegments: 4,
          readbackCacheMaxBytes: 4_096,
        },
      },
      b: {
        topicDurableLogReadbackCache: {
          readbackCacheMaxSegments: 0,
          readbackCacheMaxBytes: 0,
        },
      },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicDurableLogReadbackCache('a', { readbackCacheMaxBytes: 2_048 });
  bus.setTopicDurableLogReadbackCache('b', undefined);
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].topicDurableLogReadbackCache');
  assert.deepEqual(drift[0].expected, {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4_096,
  });
  assert.deepEqual(drift[0].actual, {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 2_048,
  });
  assert.equal(drift[1].path, 'topicRules["b"].topicDurableLogReadbackCache');
  assert.deepEqual(drift[1].expected, {
    readbackCacheMaxSegments: 0,
    readbackCacheMaxBytes: 0,
  });
  assert.equal(drift[1].actual, undefined);
});

test('applying onto a bus without a durable log fails closed and rolls back', () => {
  const bus = new EventBus();
  const target = snapshotWith({
    'a.**': { ttlMs: 5_000 },
    'z-topic': {
      topicDurableLogReadbackCache: {
        readbackCacheMaxSegments: 4,
        readbackCacheMaxBytes: 4_096,
      },
    },
  });
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-topic"].topicDurableLogReadbackCache');
      assert.match(err.message, /durableLogDir/);
      // The earlier ttlMs change applied, then rolled back.
      assert.deepEqual(err.applied, ['topicRules["a.**"].ttlMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
});

test('applying onto a bus with a log but no offload fails closed and rolls back', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  const target = snapshotWith({
    'a.**': { ttlMs: 5_000 },
    'z-topic': {
      topicDurableLogReadbackCache: {
        readbackCacheMaxSegments: 0,
        readbackCacheMaxBytes: 0,
      },
    },
  });
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-topic"].topicDurableLogReadbackCache');
      assert.match(err.message, /durableLogSegmentOffload/);
      assert.deepEqual(err.applied, ['topicRules["a.**"].ttlMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.equal(bus.getTopicDurableLogReadbackCache('z-topic'), undefined);
});

test('applyConfig clearing the override unpins back to the global bounds', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogReadbackCache('orders', {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4_096,
  });

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["orders"].topicDurableLogReadbackCache']);
  assert.equal(bus.getTopicDurableLogReadbackCache('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.deepEqual(bus.listTopicDurableLogReadbackCaches(), []);
  // The global bounds themselves are untouched by the clear.
  assert.deepEqual(bus.getDurableLogReadbackCache(), {
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: 65_536,
  });
});

test('snapshots with illegal topicDurableLogReadbackCache values are rejected without mutating', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogReadbackCache('orders', {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4_096,
  });
  const illegal: unknown[] = [
    null,
    'fast',
    5,
    [],
    {},
    { readbackCacheMaxSegments: 4 },
    { readbackCacheMaxBytes: 4_096 },
    { readbackCacheMaxSegments: -1, readbackCacheMaxBytes: 4_096 },
    { readbackCacheMaxSegments: 1.5, readbackCacheMaxBytes: 4_096 },
    { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: -1 },
    { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: 2.5 },
    { readbackCacheMaxSegments: '4', readbackCacheMaxBytes: 4_096 },
    { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: Number.NaN },
    { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: Number.POSITIVE_INFINITY },
  ];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            orders: {
              topicDurableLogReadbackCache: value as {
                readbackCacheMaxSegments: number;
                readbackCacheMaxBytes: number;
              },
            },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      String(value),
    );
  }
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('orders'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4_096,
  });
});

test('dryRun reports the bounds change without mutating', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogReadbackCache('orders', {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4_096,
  });
  const result = bus.applyConfig(
    snapshotWith({
      orders: {
        topicDurableLogReadbackCache: {
          readbackCacheMaxSegments: 0,
          readbackCacheMaxBytes: 0,
        },
      },
    }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["orders"].topicDurableLogReadbackCache',
      kind: 'topicRule',
      before: { readbackCacheMaxSegments: 4, readbackCacheMaxBytes: 4_096 },
      after: { readbackCacheMaxSegments: 0, readbackCacheMaxBytes: 0 },
    },
  ]);
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('orders'), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4_096,
  });
});

test('an old snapshot without topicDurableLogReadbackCache clears the live override', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogReadbackCache('orders', {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 4_096,
  });
  // A pre-EB-739 snapshot carries no such field: applying it is a
  // desired state with no pin, so the live override clears rather
  // than surviving silently.
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["orders"].topicDurableLogReadbackCache'));
  assert.equal(bus.getTopicDurableLogReadbackCache('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});
