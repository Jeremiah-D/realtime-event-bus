/**
 * Single-namespace durable-log segment-rotation live revision (EB-591).
 *
 * `reviseNamespaceDurableLogSegmentRotation(namespace, patch, actor?)`
 * retunes when one namespace's child log closes and archives its live
 * segment — without restarting the bus and without moving the root log
 * or any sibling namespace. A partial revision: only the fields
 * provided move (passing a field as `undefined` clears that trigger,
 * as long as at least one remains). Only that child log's triggers
 * move: the in-flight live segment keeps its start time and counted
 * entries, and the new triggers govern from the next append of that
 * namespace's topics (a tightened entry budget rotates on that next
 * append, the age budget is judged on record timestamps). The revision
 * is stored as a per-namespace override, so a namespace deleted and
 * re-registered re-opens with the stored triggers; a full
 * `setDurableLogSegmentRotation` clears every stored override. The
 * revision is a no-op with no audit when the triggers are unchanged or
 * the patch has neither field, refuses fail-closed with no durable
 * log, an unknown namespace, a namespace with no child log, a child
 * log without rotation, or an illegal trigger, and is audited as
 * `durable_log_namespace_segment_rotation_revised`
 * (`{ namespace, from, to }` — `null` when a trigger is unset).
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-seg-rot-rev-namespace-'));

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_namespace_segment_rotation_revised' });

const fullAudit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_segment_rotation_revised' });

/** Reopens a log directory and reads back one topic's live records. */
const readBack = (dir: string, topic: string) =>
  DurableTopicLog.open({ dir }).readSince(topic, 0);

/** The bus's live rotation triggers — read off the root log itself. */
const liveRotation = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog.currentSegmentRotation();

/** The live rotation triggers of one namespace's child log. */
const liveChildRotation = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!
    .currentSegmentRotation();

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

test('target namespace tightening rotates on the next append; sibling and root triggers and segments are untouched', () => {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 10 },
  });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  for (let i = 0; i < 3; i += 1) t1.publish('orders', i);
  for (let i = 0; i < 3; i += 1) t2.publish('orders', i);
  for (let i = 0; i < 3; i += 1) bus.publish('hot', i);
  assert.deepEqual(readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload), [0, 1, 2]);

  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 3 }, 'ops-oncall');

  // Only the target child log moves.
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxEntriesPerSegment: 3 });
  assert.deepEqual(liveChildRotation(bus, 't2'), { maxEntriesPerSegment: 10 });
  assert.deepEqual(liveRotation(bus), { maxEntriesPerSegment: 10 });
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    namespace: 't1',
    from: { maxEntriesPerSegment: 10, maxSegmentAgeMs: null },
    to: { maxEntriesPerSegment: 3, maxSegmentAgeMs: null },
  });

  // No immediate rotation: the three persisted records are still live.
  assert.deepEqual(readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload), [0, 1, 2]);
  // The next append trips the tightened budget (4 >= 3) and closes the
  // segment — the live file is empty again until the following append.
  t1.publish('orders', 3);
  assert.deepEqual(readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload), []);
  t1.publish('orders', 4);
  assert.deepEqual(readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload), [4]);
  // The sibling and the root never tightened: six records stay live.
  for (let i = 3; i < 6; i += 1) t2.publish('orders', i);
  assert.deepEqual(readBack(childDir(dir, 't2'), 't2/orders').map((r) => r.payload), [0, 1, 2, 3, 4, 5]);
  for (let i = 3; i < 6; i += 1) bus.publish('hot', i);
  assert.deepEqual(readBack(dir, 'hot').map((r) => r.payload), [0, 1, 2, 3, 4, 5]);
  bus.close();
});

test('loosening lets the target live segment grow past the old budget; the sibling keeps the old budget', () => {
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 3 },
  });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  for (let i = 0; i < 3; i += 1) t1.publish('orders', i);
  // The 3rd append closed the segment (3 >= 3); the live file is empty.
  assert.deepEqual(readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload), []);
  t1.publish('orders', 3);
  assert.deepEqual(readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload), [3]);

  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 100 }, 'ops-oncall');
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxEntriesPerSegment: 100 });
  assert.deepEqual(liveChildRotation(bus, 't2'), { maxEntriesPerSegment: 3 });
  for (let i = 4; i <= 8; i += 1) t1.publish('orders', i);
  // No rotation under the loosened budget: all five records stay live.
  assert.deepEqual(
    readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload),
    [3, 4, 5, 6, 7, 8],
  );
  // The sibling was never loosened: its segment still closes at 3.
  for (let i = 0; i < 3; i += 1) t2.publish('orders', i);
  assert.deepEqual(readBack(childDir(dir, 't2'), 't2/orders').map((r) => r.payload), []);
  t2.publish('orders', 3);
  assert.deepEqual(readBack(childDir(dir, 't2'), 't2/orders').map((r) => r.payload), [3]);
  assert.equal(audit(bus).length, 1);
  bus.close();
});

test('partial revision only moves the fields provided; clearing a trigger works, clearing the last is refused', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5, maxSegmentAgeMs: 1000 },
  });
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxSegmentAgeMs: 2000 });
  assert.deepEqual(liveChildRotation(bus, 't1'), {
    maxEntriesPerSegment: 5,
    maxSegmentAgeMs: 2000,
  });
  // Clearing a trigger explicitly keeps the other one.
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: undefined });
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxSegmentAgeMs: 2000 });
  // Clearing the last trigger is refused: at least one must remain.
  assert.throws(
    () => bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxSegmentAgeMs: undefined }),
    RangeError,
  );
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxSegmentAgeMs: 2000 });
  // The sibling never moved.
  assert.deepEqual(liveChildRotation(bus, 't2'), {
    maxEntriesPerSegment: 5,
    maxSegmentAgeMs: 1000,
  });
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    namespace: 't1',
    from: { maxEntriesPerSegment: 5, maxSegmentAgeMs: 2000 },
    to: { maxEntriesPerSegment: null, maxSegmentAgeMs: 2000 },
  });
  bus.close();
});

test('bus without a durable log, unknown namespace, namespace without a child log, child log without rotation, illegal values, and a bad actor all refuse with no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 3 }),
    /requires EventBusOptions\.durableLogDir to be set/,
  );

  const noRotation = new EventBus({ durableLogDir: freshDir() });
  noRotation.createNamespace('t1');
  assert.throws(
    () => noRotation.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 3 }),
    /requires EventBusOptions\.durableLogSegmentRotation to be set/,
  );

  const logged = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5, maxSegmentAgeMs: 1000 },
  });
  logged.createNamespace('t1');
  assert.throws(
    () => logged.reviseNamespaceDurableLogSegmentRotation('nope', { maxEntriesPerSegment: 3 }, 'ops'),
    /unknown namespace "nope"/,
  );
  assert.throws(
    () => logged.reviseNamespaceDurableLogSegmentRotation('', { maxEntriesPerSegment: 3 }, 'ops'),
    /namespace prefix must be a non-empty string/,
  );
  assert.throws(
    () => logged.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 3 }, ''),
    RangeError,
  );
  for (const bad of [
    { maxEntriesPerSegment: 0 },
    { maxEntriesPerSegment: -1 },
    { maxEntriesPerSegment: 1.5 },
    { maxEntriesPerSegment: Number.NaN },
    { maxEntriesPerSegment: '3' },
    { maxSegmentAgeMs: 0 },
    { maxSegmentAgeMs: -1 },
    { maxSegmentAgeMs: Number.NaN },
    { maxSegmentAgeMs: Infinity },
  ]) {
    assert.throws(
      () => logged.reviseNamespaceDurableLogSegmentRotation('t1', bad as never),
      RangeError,
    );
  }
  // Clearing the last trigger is refused.
  const single = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  single.createNamespace('t1');
  assert.throws(
    () => single.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: undefined }),
    RangeError,
  );
  assert.deepEqual(liveChildRotation(single, 't1'), { maxEntriesPerSegment: 5 });
  assert.equal(audit(single).length, 0);
  single.close();

  // A namespace registered before the durable log was enabled has no
  // child log: its topics fall back to the root log, which the full
  // revision already covers, so the single-namespace revision refuses.
  const early = new EventBus({});
  early.createNamespace('early');
  early.setDurableLog(freshDir());
  early.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 });
  assert.throws(
    () => early.reviseNamespaceDurableLogSegmentRotation('early', { maxEntriesPerSegment: 3 }, 'ops'),
    /was registered before the durable log was enabled and has no child log/,
  );

  // The failed calls left the live triggers and the audit untouched.
  assert.deepEqual(liveChildRotation(logged, 't1'), {
    maxEntriesPerSegment: 5,
    maxSegmentAgeMs: 1000,
  });
  assert.deepEqual(liveRotation(logged), { maxEntriesPerSegment: 5, maxSegmentAgeMs: 1000 });
  assert.equal(audit(logged).length, 0);
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(noRotation).length, 0);
  assert.equal(
    early.getSubscriptionAudit({ action: 'durable_log_namespace_segment_rotation_revised' }).length,
    0,
  );

  // A valid revision afterwards still works on the untouched triggers.
  logged.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 7 }, 'ops');
  assert.equal(audit(logged).length, 1);
  assert.deepEqual(audit(logged)[0].detail, {
    namespace: 't1',
    from: { maxEntriesPerSegment: 5, maxSegmentAgeMs: 1000 },
    to: { maxEntriesPerSegment: 7, maxSegmentAgeMs: 1000 },
  });
  assert.deepEqual(liveChildRotation(logged, 't1'), {
    maxEntriesPerSegment: 7,
    maxSegmentAgeMs: 1000,
  });
  assert.deepEqual(liveRotation(logged), { maxEntriesPerSegment: 5, maxSegmentAgeMs: 1000 });
  logged.close();
  noRotation.close();
  early.close();
});

test('an identical revision and an empty patch are no-ops with no audit', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5, maxSegmentAgeMs: 1000 },
  });
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogSegmentRotation('t1', {
    maxEntriesPerSegment: 5,
    maxSegmentAgeMs: 1000,
  });
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 5 });
  bus.reviseNamespaceDurableLogSegmentRotation('t1', {});
  assert.equal(audit(bus).length, 0);
  assert.deepEqual(liveChildRotation(bus, 't1'), {
    maxEntriesPerSegment: 5,
    maxSegmentAgeMs: 1000,
  });

  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 7 }, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 7 }, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(liveChildRotation(bus, 't1'), {
    maxEntriesPerSegment: 7,
    maxSegmentAgeMs: 1000,
  });
  assert.deepEqual(liveRotation(bus), { maxEntriesPerSegment: 5, maxSegmentAgeMs: 1000 });
  bus.close();
});

test('delete and re-register re-applies the stored override', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 10 },
  });
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 3 });
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxEntriesPerSegment: 3 });
  bus.deleteNamespace('t1');
  bus.createNamespace('t1');
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxEntriesPerSegment: 3 });
  assert.deepEqual(liveRotation(bus), { maxEntriesPerSegment: 10 });
  // Re-registration does not audit.
  assert.equal(audit(bus).length, 1);
  bus.close();
});

test('a full revision resets the stored override', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 10 },
  });
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxEntriesPerSegment: 3 });
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxEntriesPerSegment: 3 });

  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 7 }, 'ops');
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxEntriesPerSegment: 7 });
  assert.deepEqual(liveRotation(bus), { maxEntriesPerSegment: 7 });
  assert.equal(audit(bus).length, 1);
  assert.equal(fullAudit(bus).length, 1);

  // The override is gone: a re-registered namespace opens with the
  // new bus triggers, not the old per-namespace ones.
  bus.deleteNamespace('t1');
  bus.createNamespace('t1');
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxEntriesPerSegment: 7 });
  assert.equal(audit(bus).length, 1);
  bus.close();
});

test('audit detail is exact with null for unset triggers, and a namespace revision never writes the full-revision audit action', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 10 },
  });
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxSegmentAgeMs: 5000 }, 'ops-lead');
  assert.deepEqual(audit(bus)[0].detail, {
    namespace: 't1',
    from: { maxEntriesPerSegment: 10, maxSegmentAgeMs: null },
    to: { maxEntriesPerSegment: 10, maxSegmentAgeMs: 5000 },
  });
  assert.deepEqual(liveRotation(bus), { maxEntriesPerSegment: 10 });
  // Revising back to a single trigger records null for the cleared one.
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxSegmentAgeMs: undefined });
  assert.deepEqual(audit(bus)[1].detail, {
    namespace: 't1',
    from: { maxEntriesPerSegment: 10, maxSegmentAgeMs: 5000 },
    to: { maxEntriesPerSegment: 10, maxSegmentAgeMs: null },
  });
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(liveChildRotation(bus, 't1'), { maxEntriesPerSegment: 10 });
  // A namespace revision never writes the full-revision audit action.
  assert.deepEqual(fullAudit(bus), []);
  bus.close();
});

test('maxSegmentAgeMs is judged on record timestamps: a revised age rotates the aged segment of that namespace only', () => {
  const dir = freshDir();
  const clock = { nowMs: 1000, now: () => clock.nowMs };
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxSegmentAgeMs: 5000 },
    now: clock.now,
  });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  t1.publish('orders', 'a'); // segment starts at t=1000.
  t2.publish('orders', 'a');
  bus.reviseNamespaceDurableLogSegmentRotation('t1', { maxSegmentAgeMs: 2000 });
  // At t=2500 the segment is only 1500ms old — no rotation yet.
  clock.nowMs = 2500;
  t1.publish('orders', 'b');
  assert.deepEqual(readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload), ['a', 'b']);
  // At t=4000 the segment is 3000ms old — past the revised 2000ms age.
  clock.nowMs = 4000;
  t1.publish('orders', 'c');
  assert.deepEqual(readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload), []);
  t1.publish('orders', 'd');
  assert.deepEqual(readBack(childDir(dir, 't1'), 't1/orders').map((r) => r.payload), ['d']);
  // The sibling still runs the old 5000ms age: its segment never rotated.
  t2.publish('orders', 'b');
  t2.publish('orders', 'c');
  assert.deepEqual(
    readBack(childDir(dir, 't2'), 't2/orders').map((r) => r.payload),
    ['a', 'b', 'c'],
  );
  assert.equal(audit(bus).length, 1);
  bus.close();
});
