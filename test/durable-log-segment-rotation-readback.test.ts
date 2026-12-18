/**
 * Bus-global durable-log segment-rotation triggers readback (EB-663).
 *
 * `getDurableLogSegmentRotation()` returns the live bus-global
 * triggers the per-topic (EB-615) and per-namespace (EB-620)
 * overrides fall back to — `undefined` when rotation is not
 * configured, otherwise a fresh copy. Overrides never move the root
 * reading; a global move clears them and the reading reports the new
 * triggers. Read-only: no audit entry.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-seg-rot-readback-'));

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_segment_rotation_revised' });

test('no durable log reads undefined', () => {
  const bus = new EventBus({});
  assert.equal(bus.getDurableLogSegmentRotation(), undefined);
});

test('durable log without rotation reads undefined', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  assert.equal(bus.getDurableLogSegmentRotation(), undefined);
});

test('construction triggers read back exactly', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 10, maxSegmentAgeMs: 5000 },
  });
  assert.deepEqual(bus.getDurableLogSegmentRotation(), {
    maxEntriesPerSegment: 10,
    maxSegmentAgeMs: 5000,
  });
});

test('live enable (EB-566) is reflected in the readback', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.publish('hot', 1);
  assert.equal(bus.getDurableLogSegmentRotation(), undefined);
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 4 });
  assert.deepEqual(bus.getDurableLogSegmentRotation(), { maxEntriesPerSegment: 4 });
});

test('partial patch merges and clearing one trigger is reflected', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 10, maxSegmentAgeMs: 5000 },
  });
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 3 });
  assert.deepEqual(bus.getDurableLogSegmentRotation(), {
    maxEntriesPerSegment: 3,
    maxSegmentAgeMs: 5000,
  });
  bus.setDurableLogSegmentRotation({ maxSegmentAgeMs: undefined });
  const read = bus.getDurableLogSegmentRotation();
  assert.equal(read?.maxEntriesPerSegment, 3);
  assert.equal(read?.maxSegmentAgeMs, undefined);
});

test('returned copy is mutation-isolated, including the construction object', () => {
  const options = { maxEntriesPerSegment: 10 };
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: options,
  });
  const read = bus.getDurableLogSegmentRotation()!;
  read.maxEntriesPerSegment = 1;
  assert.deepEqual(bus.getDurableLogSegmentRotation(), { maxEntriesPerSegment: 10 });
  options.maxEntriesPerSegment = 2;
  assert.deepEqual(bus.getDurableLogSegmentRotation(), { maxEntriesPerSegment: 10 });
});

test('topic and namespace overrides do not move the root reading', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 10 },
  });
  bus.createNamespace('t1');
  bus.setTopicDurableLogSegmentRotation('hot', { maxEntriesPerSegment: 2 });
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 3 });
  assert.deepEqual(bus.getDurableLogSegmentRotation(), { maxEntriesPerSegment: 10 });
  assert.deepEqual(bus.getTopicDurableLogSegmentRotation('hot'), {
    maxEntriesPerSegment: 2,
  });
  assert.deepEqual(bus.getNamespaceDurableLogSegmentRotation('t1'), {
    maxEntriesPerSegment: 3,
  });
});

test('global move clears overrides and the root reads the new triggers', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 10 },
  });
  bus.createNamespace('t1');
  bus.setTopicDurableLogSegmentRotation('hot', { maxEntriesPerSegment: 2 });
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 3 });
  bus.setDurableLogSegmentRotation({ maxSegmentAgeMs: 9000 });
  assert.deepEqual(bus.getDurableLogSegmentRotation(), {
    maxEntriesPerSegment: 10,
    maxSegmentAgeMs: 9000,
  });
  assert.equal(bus.getTopicDurableLogSegmentRotation('hot'), undefined);
  assert.equal(bus.getNamespaceDurableLogSegmentRotation('t1'), undefined);
});

test('readback is read-only: no audit entry', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 10 },
  });
  bus.getDurableLogSegmentRotation();
  bus.getDurableLogSegmentRotation();
  assert.equal(audit(bus).length, 0);
});
