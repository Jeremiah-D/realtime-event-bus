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
 * offload local-retain segment-count override (EB-740).
 * `TopicRuleConfig.topicDurableLogRetainLocalSegments` round-trips
 * the `setTopicDurableLogRetainLocalSegments` count through export /
 * apply / drift, so restoring a bus never silently unpins a
 * compliance topic's full local retention (or a cold topic's
 * keep-nothing-local count) back onto the live global count. Only
 * the count travels — never the uploaded-segment list or manifest
 * state, and the bus-wide count itself is not snapshotted. Three
 * states stay distinct: absent follows the global count, `0` keeps
 * nothing local, and `null` encodes the `Infinity` full-retention
 * pin (JSON has no `Infinity`). Applying an override onto a bus
 * without a durable log, or with a log but no segment offload,
 * fails closed (the setter throws, the apply rolls back) instead of
 * silently skipping it.
 */

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-config-topic-retain-local-'));

/** In-memory `RemoteSegmentS3Client`; the retain count never touches it here. */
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

function offloadBus(globalRetainLocalSegments = 2) {
  return new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: {
      s3: new MemoryS3(),
      retainLocalSegments: globalRetainLocalSegments,
    },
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

test('exportBusConfig includes topicDurableLogRetainLocalSegments per topic, Infinity as null and 0 written out', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogRetainLocalSegments('compliance', Infinity);
  bus.setTopicDurableLogRetainLocalSegments('cold', 0);
  bus.setTopicDurableLogRetainLocalSegments('orders.eu', 3);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['compliance'], {
    topicDurableLogRetainLocalSegments: null,
  });
  assert.deepEqual(snap.topicRules['cold'], {
    topicDurableLogRetainLocalSegments: 0,
  });
  assert.deepEqual(snap.topicRules['orders.eu'], {
    topicDurableLogRetainLocalSegments: 3,
  });
  assert.deepEqual(Object.keys(snap.topicRules), ['cold', 'compliance', 'orders.eu']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig round-trips counts onto a bus with log and offload', () => {
  const source = offloadBus();
  source.setTopicDurableLogRetainLocalSegments('compliance', Infinity);
  source.setTopicDurableLogRetainLocalSegments('cold', 0);
  source.setTopicDurableLogRetainLocalSegments('orders', 3);
  const snap = source.exportBusConfig();

  const bus = offloadBus(5);
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, [
    'topicRules["cold"].topicDurableLogRetainLocalSegments',
    'topicRules["compliance"].topicDurableLogRetainLocalSegments',
    'topicRules["orders"].topicDurableLogRetainLocalSegments',
  ]);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('compliance'), Infinity);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('cold'), 0);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('orders'), 3);
  assert.deepEqual(bus.detectConfigDrift(), []);
});

test('restored null pin resists later global tightening', () => {
  const bus = offloadBus(5);
  bus.applyConfig(
    snapshotWith({ compliance: { topicDurableLogRetainLocalSegments: null } }),
  );
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('compliance'), Infinity);

  // Tightening the global count must not unpin the topic (and is
  // not drift: the global count is not snapshotted).
  bus.setDurableLogRetainLocalSegments(0);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('compliance'), Infinity);
  assert.deepEqual(bus.detectConfigDrift(), []);
});

test('restored 0 pin resists later global loosening', () => {
  const bus = offloadBus(0);
  bus.applyConfig(snapshotWith({ cold: { topicDurableLogRetainLocalSegments: 0 } }));
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('cold'), 0);

  bus.setDurableLogRetainLocalSegments(10);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('cold'), 0);
  assert.deepEqual(bus.detectConfigDrift(), []);
});

test('detectConfigDrift reports count changes incl. null <-> number and removals', () => {
  const bus = offloadBus();
  bus.applyConfig(
    snapshotWith({
      a: { topicDurableLogRetainLocalSegments: null },
      b: { topicDurableLogRetainLocalSegments: 2 },
      c: { topicDurableLogRetainLocalSegments: 0 },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicDurableLogRetainLocalSegments('a', 4);
  bus.setTopicDurableLogRetainLocalSegments('b', Infinity);
  bus.setTopicDurableLogRetainLocalSegments('c', undefined);
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 3);
  assert.equal(drift[0].path, 'topicRules["a"].topicDurableLogRetainLocalSegments');
  assert.equal(drift[0].expected, null);
  assert.equal(drift[0].actual, 4);
  assert.equal(drift[1].path, 'topicRules["b"].topicDurableLogRetainLocalSegments');
  assert.equal(drift[1].expected, 2);
  assert.equal(drift[1].actual, null);
  assert.equal(drift[2].path, 'topicRules["c"].topicDurableLogRetainLocalSegments');
  assert.equal(drift[2].expected, 0);
  assert.equal(drift[2].actual, undefined);
});

test('applying onto a bus without a durable log fails closed and rolls back', () => {
  const bus = new EventBus();
  const target = snapshotWith({
    'a.**': { ttlMs: 5_000 },
    'z-topic': { topicDurableLogRetainLocalSegments: null },
  });
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(
        err.failedPath,
        'topicRules["z-topic"].topicDurableLogRetainLocalSegments',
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

test('applying onto a bus with a log but no offload fails closed and rolls back', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  const target = snapshotWith({
    'a.**': { ttlMs: 5_000 },
    'z-topic': { topicDurableLogRetainLocalSegments: 0 },
  });
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(
        err.failedPath,
        'topicRules["z-topic"].topicDurableLogRetainLocalSegments',
      );
      assert.match(err.message, /durableLogSegmentOffload/);
      assert.deepEqual(err.applied, ['topicRules["a.**"].ttlMs']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('z-topic'), undefined);
});

test('applyConfig clearing the override unpins back to the global count', () => {
  const bus = offloadBus(2);
  bus.setTopicDurableLogRetainLocalSegments('orders', 3);

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, [
    'topicRules["orders"].topicDurableLogRetainLocalSegments',
  ]);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('orders'), undefined);
  assert.deepEqual(bus.detectConfigDrift(), []);
});

test('snapshots with illegal topicDurableLogRetainLocalSegments values are rejected without mutating', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogRetainLocalSegments('orders', 3);
  const illegal: unknown[] = [
    -1,
    1.5,
    Number.NaN,
    '3',
    true,
    {},
    [],
    // Raw Infinity is not the encoding — null is.
    Number.POSITIVE_INFINITY,
  ];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            orders: {
              topicDurableLogRetainLocalSegments: value as number | null,
            },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      String(value),
    );
  }
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('orders'), 3);
});

test('dryRun reports the count change without mutating', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogRetainLocalSegments('orders', 3);
  const result = bus.applyConfig(
    snapshotWith({ orders: { topicDurableLogRetainLocalSegments: null } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["orders"].topicDurableLogRetainLocalSegments',
      kind: 'topicRule',
      before: 3,
      after: null,
    },
  ]);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('orders'), 3);
});

test('an old snapshot without topicDurableLogRetainLocalSegments clears the live override', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogRetainLocalSegments('orders', Infinity);
  // A pre-EB-740 snapshot carries no such field: applying it is a
  // desired state with no pin, so the live override clears rather
  // than surviving silently.
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(
    result.applied.includes(
      'topicRules["orders"].topicDurableLogRetainLocalSegments',
    ),
  );
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('orders'), undefined);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('JSON round-trip keeps null decoding to the Infinity pin', () => {
  const source = offloadBus();
  source.setTopicDurableLogRetainLocalSegments('compliance', Infinity);
  source.setTopicDurableLogRetainLocalSegments('cold', 0);
  const wire = JSON.stringify(source.exportBusConfig());
  // The wire form carries null, never a bare Infinity token.
  assert.match(wire, /"topicDurableLogRetainLocalSegments":null/);
  assert.doesNotMatch(wire, /Infinity/);

  const bus = offloadBus(1);
  bus.applyConfig(JSON.parse(wire));
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('compliance'), Infinity);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('cold'), 0);
  assert.deepEqual(bus.detectConfigDrift(), []);
});
