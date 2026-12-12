/**
 * Single-namespace durable-log override readback getters (EB-620).
 *
 * The three per-namespace durable-log overrides — segment rotation
 * (EB-591), age-retention bound (EB-606), publish-dedup journal bound
 * (EB-609) — were write-only from outside: the stored divergence lived
 * in private maps with no readback, unlike the per-topic overrides
 * (EB-388/612/615). `getNamespaceDurableLogSegmentRotation(namespace)` /
 * `listNamespaceDurableLogSegmentRotations()`,
 * `getNamespaceDurableLogMaxAgeMs(namespace)` /
 * `listNamespaceDurableLogMaxAgeMs()`, and
 * `getNamespaceDurableLogPublishDedupMaxEntries(namespace)` /
 * `listNamespaceDurableLogPublishDedupMaxEntries()` observe the live
 * overrides: `undefined` means no override is installed (the namespace
 * follows the live bus-global value), an unknown namespace reads the
 * same way instead of throwing, lists come back in installation order,
 * and returned trigger objects are fresh copies. The three dimensions
 * keep their distinct mutual-exclusion rules under readback: the
 * max-age and publish-dedup overrides pin their namespace against
 * later global moves, while a full `setDurableLogSegmentRotation`
 * clears every stored rotation override; a namespace deleted and
 * re-registered still reads back its stored overrides. Pure reads —
 * no journal touch, no audit writes.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-namespace-override-getters-'));

/** A bus with rotation configured and two namespaces registered. */
function busWithNamespaces() {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxAgeMs: 10_000,
    durableLogSegmentRotation: { maxEntriesPerSegment: 10, maxSegmentAgeMs: 60_000 },
  });
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  return bus;
}

/** Installs one override of each dimension on `namespace`. */
function installAll(bus: EventBus, namespace: string) {
  bus.reviseNamespaceDurableLogSegmentRotation(namespace, { maxEntriesPerSegment: 3 });
  bus.reviseNamespaceDurableLogMaxAgeMs(namespace, 1000);
  bus.reviseNamespaceDurableLogPublishDedupMaxEntries(namespace, 42);
}

test('all three dimensions roundtrip through get and list', () => {
  const bus = busWithNamespaces();
  installAll(bus, 't1');

  assert.deepEqual(bus.getNamespaceDurableLogSegmentRotation('t1'), {
    maxEntriesPerSegment: 3,
    maxSegmentAgeMs: 60_000,
  });
  assert.deepEqual(bus.listNamespaceDurableLogSegmentRotations(), [
    { namespace: 't1', triggers: { maxEntriesPerSegment: 3, maxSegmentAgeMs: 60_000 } },
  ]);
  assert.equal(bus.getNamespaceDurableLogMaxAgeMs('t1'), 1000);
  assert.deepEqual(bus.listNamespaceDurableLogMaxAgeMs(), [
    { namespace: 't1', maxAgeMs: 1000 },
  ]);
  assert.equal(bus.getNamespaceDurableLogPublishDedupMaxEntries('t1'), 42);
  assert.deepEqual(bus.listNamespaceDurableLogPublishDedupMaxEntries(), [
    { namespace: 't1', publishDedupMaxEntries: 42 },
  ]);
  bus.close();
});

test('no override and unknown namespace both read undefined; lists start empty', () => {
  const bus = busWithNamespaces();

  for (const namespace of ['t1', 'never-registered']) {
    assert.equal(bus.getNamespaceDurableLogSegmentRotation(namespace), undefined);
    assert.equal(bus.getNamespaceDurableLogMaxAgeMs(namespace), undefined);
    assert.equal(bus.getNamespaceDurableLogPublishDedupMaxEntries(namespace), undefined);
  }
  assert.deepEqual(bus.listNamespaceDurableLogSegmentRotations(), []);
  assert.deepEqual(bus.listNamespaceDurableLogMaxAgeMs(), []);
  assert.deepEqual(bus.listNamespaceDurableLogPublishDedupMaxEntries(), []);
  bus.close();
});

test('a bus with no durable log reads undefined instead of throwing', () => {
  const bus = new EventBus();
  assert.equal(bus.getNamespaceDurableLogSegmentRotation('t1'), undefined);
  assert.equal(bus.getNamespaceDurableLogMaxAgeMs('t1'), undefined);
  assert.equal(bus.getNamespaceDurableLogPublishDedupMaxEntries('t1'), undefined);
  assert.deepEqual(bus.listNamespaceDurableLogSegmentRotations(), []);
  assert.deepEqual(bus.listNamespaceDurableLogMaxAgeMs(), []);
  assert.deepEqual(bus.listNamespaceDurableLogPublishDedupMaxEntries(), []);
  bus.close();
});

test('clearing the max-age override reads back undefined and leaves the list', () => {
  const bus = busWithNamespaces();
  installAll(bus, 't1');

  bus.reviseNamespaceDurableLogMaxAgeMs('t1', undefined);

  assert.equal(bus.getNamespaceDurableLogMaxAgeMs('t1'), undefined);
  assert.deepEqual(bus.listNamespaceDurableLogMaxAgeMs(), []);
  // The other dimensions are untouched by the clear.
  assert.deepEqual(bus.getNamespaceDurableLogSegmentRotation('t1'), {
    maxEntriesPerSegment: 3,
    maxSegmentAgeMs: 60_000,
  });
  assert.equal(bus.getNamespaceDurableLogPublishDedupMaxEntries('t1'), 42);
  bus.close();
});

test('global revisions pin max-age and dedup overrides but clear rotation overrides', () => {
  const bus = busWithNamespaces();
  installAll(bus, 't1');

  bus.setDurableLogMaxAgeMs(500);
  bus.setDurableLogPublishDedupMaxEntries(7);
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 20 });

  // EB-606 / EB-609 pins survive the global moves.
  assert.equal(bus.getNamespaceDurableLogMaxAgeMs('t1'), 1000);
  assert.deepEqual(bus.listNamespaceDurableLogMaxAgeMs(), [
    { namespace: 't1', maxAgeMs: 1000 },
  ]);
  assert.equal(bus.getNamespaceDurableLogPublishDedupMaxEntries('t1'), 42);
  assert.deepEqual(bus.listNamespaceDurableLogPublishDedupMaxEntries(), [
    { namespace: 't1', publishDedupMaxEntries: 42 },
  ]);
  // EB-591: the global rotation move resets per-namespace divergence.
  assert.equal(bus.getNamespaceDurableLogSegmentRotation('t1'), undefined);
  assert.deepEqual(bus.listNamespaceDurableLogSegmentRotations(), []);
  bus.close();
});

test('a deleted and re-registered namespace still reads back its stored overrides', () => {
  const bus = busWithNamespaces();
  installAll(bus, 't1');

  bus.deleteNamespace('t1');
  bus.createNamespace('t1');

  assert.deepEqual(bus.getNamespaceDurableLogSegmentRotation('t1'), {
    maxEntriesPerSegment: 3,
    maxSegmentAgeMs: 60_000,
  });
  assert.equal(bus.getNamespaceDurableLogMaxAgeMs('t1'), 1000);
  assert.equal(bus.getNamespaceDurableLogPublishDedupMaxEntries('t1'), 42);
  assert.deepEqual(bus.listNamespaceDurableLogSegmentRotations(), [
    { namespace: 't1', triggers: { maxEntriesPerSegment: 3, maxSegmentAgeMs: 60_000 } },
  ]);
  bus.close();
});

test('mutating returned trigger copies does not move the live override', () => {
  const bus = busWithNamespaces();
  installAll(bus, 't1');

  const got = bus.getNamespaceDurableLogSegmentRotation('t1')!;
  got.maxEntriesPerSegment = 999;
  got.maxSegmentAgeMs = undefined;
  const listed = bus.listNamespaceDurableLogSegmentRotations();
  listed[0].triggers.maxEntriesPerSegment = 555;
  listed[0].namespace = 'moved';

  assert.deepEqual(bus.getNamespaceDurableLogSegmentRotation('t1'), {
    maxEntriesPerSegment: 3,
    maxSegmentAgeMs: 60_000,
  });
  assert.deepEqual(bus.listNamespaceDurableLogSegmentRotations(), [
    { namespace: 't1', triggers: { maxEntriesPerSegment: 3, maxSegmentAgeMs: 60_000 } },
  ]);
  bus.close();
});

test('lists come back in installation order across namespaces', () => {
  const bus = busWithNamespaces();
  bus.createNamespace('t3');

  // Install in t2, t1, t3 order — the lists keep that order, not
  // registration or alphabetical order.
  for (const [namespace, bound] of [['t2', 200], ['t1', 100], ['t3', 300]] as const) {
    bus.reviseNamespaceDurableLogSegmentRotation(namespace, {
      maxEntriesPerSegment: bound,
    });
    bus.reviseNamespaceDurableLogMaxAgeMs(namespace, bound * 10);
    bus.reviseNamespaceDurableLogPublishDedupMaxEntries(namespace, bound);
  }

  assert.deepEqual(
    bus.listNamespaceDurableLogSegmentRotations().map((row) => row.namespace),
    ['t2', 't1', 't3'],
  );
  assert.deepEqual(bus.listNamespaceDurableLogMaxAgeMs(), [
    { namespace: 't2', maxAgeMs: 2000 },
    { namespace: 't1', maxAgeMs: 1000 },
    { namespace: 't3', maxAgeMs: 3000 },
  ]);
  assert.deepEqual(bus.listNamespaceDurableLogPublishDedupMaxEntries(), [
    { namespace: 't2', publishDedupMaxEntries: 200 },
    { namespace: 't1', publishDedupMaxEntries: 100 },
    { namespace: 't3', publishDedupMaxEntries: 300 },
  ]);
  bus.close();
});

test('reads write no audit entries', () => {
  const bus = busWithNamespaces();
  installAll(bus, 't1');
  const before = bus.getSubscriptionAudit().length;

  bus.getNamespaceDurableLogSegmentRotation('t1');
  bus.listNamespaceDurableLogSegmentRotations();
  bus.getNamespaceDurableLogMaxAgeMs('t1');
  bus.listNamespaceDurableLogMaxAgeMs();
  bus.getNamespaceDurableLogPublishDedupMaxEntries('t1');
  bus.listNamespaceDurableLogPublishDedupMaxEntries();

  assert.equal(bus.getSubscriptionAudit().length, before);
  bus.close();
});
