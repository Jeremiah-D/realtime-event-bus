/**
 * Manual durable-log segment-rotation trigger for the whole log at
 * once (EB-627): `triggerAllDurableLogSegmentRotation(topic?, actor?)`
 * seals the live segment of one topic — or of every topic with live
 * records when no topic is given — on the root log first, then on
 * each namespace child log in registration order, the one-call
 * combination of the root trigger (EB-572) and the namespace trigger
 * (EB-575), audited once as `durable_log_all_segment_rotation_triggered`
 * with the sealed topics overall and per log, never segment names or
 * seqs. A namespace registered before the durable log was enabled has
 * no child log and is skipped, its topics having fallen back to the
 * root log, which the root pass already covers; a child log with no
 * rotation configured is skipped with `skipped: true` rather than
 * aborting the whole seal. A bus with no durable log, or a root log
 * with no rotation configured, refuses fail-closed — enable rotation
 * live with `setDurableLogSegmentRotation` (EB-566) first.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-all-rotation-trigger-'));

/** Polls until `cond()` is true or the timeout elapses. */
async function waitFor(cond: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (cond()) return;
    if (Date.now() > deadline) throw new Error('timed out waiting for condition');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

const segmentFiles = (dir: string, ext: '.jsonl.gz' | '.jsonl.tmp') =>
  existsSync(dir) ? readdirSync(dir).filter((f) => f.endsWith(ext)) : [];

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

/** Waits until the topic's closed segment is fully archived (gz + index, tmp gone) in `dir`. */
async function waitForArchived(dir: string, topic: string): Promise<void> {
  const prefix = `${encodeURIComponent(topic)}.seg-`;
  await waitFor(
    () =>
      segmentFiles(dir, '.jsonl.tmp').filter((f) => f.startsWith(prefix)).length === 0 &&
      segmentFiles(dir, '.jsonl.gz').filter((f) => f.startsWith(prefix)).length > 0,
  );
}

/** The archive index entries for one topic in `dir`, in index order. */
const archiveIndex = (dir: string, topic: string) => {
  const indexPath = join(dir, '__archive_index.jsonl');
  if (!existsSync(indexPath)) return [];
  return readFileSync(indexPath, 'utf8')
    .trim()
    .split('\n')
    .filter((line) => line.length > 0)
    .map((line) => JSON.parse(line))
    .filter((entry) => entry.topic === topic);
};

/** A bus with segment rotation on its durable log (budget far above the test volumes). */
function rotationBus(dir?: string): EventBus {
  return new EventBus({
    durableLogDir: dir ?? freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 100 },
  });
}

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_all_segment_rotation_triggered' });

/** One namespace's child log object. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

test('one trigger seals the root log and every namespace child log, each archive index recording its real seq range', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  bus.publish('root', 0);
  bus.publish('root', 1);
  t1.publish('orders', 0);
  t1.publish('orders', 1);
  t1.publish('orders', 2);
  t2.publish('orders', 0);
  assert.deepEqual(bus.triggerAllDurableLogSegmentRotation(), {
    rotated: ['root', 't1/orders', 't2/orders'],
    root: { rotated: ['root'] },
    namespaces: [
      { namespace: 't1', rotated: ['t1/orders'] },
      { namespace: 't2', rotated: ['t2/orders'] },
    ],
  });
  await waitForArchived(dir, 'root');
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
  await waitForArchived(childDir(dir, 't2'), 't2/orders');
  assert.equal(archiveIndex(dir, 'root')[0].seqEnd, 2);
  assert.equal(archiveIndex(childDir(dir, 't1'), 't1/orders')[0].seqStart, 1);
  assert.equal(archiveIndex(childDir(dir, 't1'), 't1/orders')[0].seqEnd, 3);
  assert.equal(archiveIndex(childDir(dir, 't2'), 't2/orders')[0].seqEnd, 1);
});

test('a topic filter seals only that topic, on whichever log holds it', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  bus.publish('root', 0);
  t1.publish('orders', 0);
  t2.publish('orders', 0);
  // A namespaced topic matches only its own child log; the root log
  // and the sibling namespace seal nothing for it.
  assert.deepEqual(bus.triggerAllDurableLogSegmentRotation('t1/orders'), {
    rotated: ['t1/orders'],
    root: { rotated: [] },
    namespaces: [
      { namespace: 't1', rotated: ['t1/orders'] },
      { namespace: 't2', rotated: [] },
    ],
  });
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
  assert.equal(archiveIndex(dir, 'root').length, 0);
  assert.equal(archiveIndex(childDir(dir, 't2'), 't2/orders').length, 0);
  // A root topic matches only the root log.
  assert.deepEqual(bus.triggerAllDurableLogSegmentRotation('root'), {
    rotated: ['root'],
    root: { rotated: ['root'] },
    namespaces: [
      { namespace: 't1', rotated: [] },
      { namespace: 't2', rotated: [] },
    ],
  });
  await waitForArchived(dir, 'root');
  assert.equal(archiveIndex(childDir(dir, 't2'), 't2/orders').length, 0);
});

test('a namespace registered before the durable log was enabled is skipped and covered by the root pass', async () => {
  const dir = freshDir();
  const bus = new EventBus({});
  const early = bus.createNamespace('early');
  bus.setDurableLog(dir);
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100 });
  const late = bus.createNamespace('late');
  bus.publish('root', 0);
  early.publish('orders', 0);
  early.publish('orders', 1);
  late.publish('orders', 0);
  const result = bus.triggerAllDurableLogSegmentRotation();
  // `early` has no child log and no namespaces entry; its topic fell
  // back to the root log and seals in the root pass instead.
  assert.deepEqual([...result.root.rotated].sort(), ['early/orders', 'root']);
  assert.deepEqual(result.namespaces, [{ namespace: 'late', rotated: ['late/orders'] }]);
  assert.deepEqual([...result.rotated].sort(), ['early/orders', 'late/orders', 'root']);
  await waitForArchived(dir, 'early/orders');
  await waitForArchived(childDir(dir, 'late'), 'late/orders');
  assert.equal(archiveIndex(dir, 'early/orders')[0].seqEnd, 2);
});

test('a child log with no rotation configured is skipped with a marker and does not abort the rest', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  bus.publish('root', 0);
  t1.publish('orders', 0);
  t2.publish('orders', 0);
  // No public path leaves one child unconfigured while the root is
  // configured (the enable fans out, EB-566); stub the child's
  // rotation view to exercise the defensive skip branch.
  const child = childLog(bus, 't1') as unknown as {
    currentSegmentRotation: () => undefined;
  };
  child.currentSegmentRotation = () => undefined;
  assert.deepEqual(bus.triggerAllDurableLogSegmentRotation(), {
    rotated: ['root', 't2/orders'],
    root: { rotated: ['root'] },
    namespaces: [
      { namespace: 't1', rotated: [], skipped: true },
      { namespace: 't2', rotated: ['t2/orders'] },
    ],
  });
  await waitForArchived(dir, 'root');
  await waitForArchived(childDir(dir, 't2'), 't2/orders');
  // The skipped tenant's live records are untouched and unsealed.
  assert.equal(archiveIndex(childDir(dir, 't1'), 't1/orders').length, 0);
  assert.deepEqual(
    childLog(bus, 't1')
      .readSince('t1/orders', 0)
      .map((r) => r.payload),
    [0],
  );
  assert.deepEqual(audit(bus)[0].detail, {
    topics: ['root', 't2/orders'],
    root: { topics: ['root'] },
    namespaces: [
      { namespace: 't1', topics: [], skipped: true },
      { namespace: 't2', topics: ['t2/orders'] },
    ],
  });
});

test('bus without a durable log refuses; a bad actor refuses; an empty or non-string topic refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerAllDurableLogSegmentRotation(),
    /requires EventBusOptions.durableLogDir/,
  );
  const logged = rotationBus();
  logged.createNamespace('t1');
  assert.throws(() => logged.triggerAllDurableLogSegmentRotation(undefined, ''), RangeError);
  assert.throws(() => logged.triggerAllDurableLogSegmentRotation('', 'ops'), /non-empty string/);
  assert.throws(
    () => logged.triggerAllDurableLogSegmentRotation(42 as never),
    /non-empty string/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('root log without rotation refuses fail-closed, and enabling rotation live unlocks the all-log trigger', async () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  bus.publish('root', 0);
  t1.publish('orders', 0);
  t1.publish('orders', 1);
  assert.throws(
    () => bus.triggerAllDurableLogSegmentRotation(),
    /durableLogSegmentRotation/,
  );
  assert.equal(audit(bus).length, 0);
  // EB-566: the enable fans out to the child logs, so the all-log
  // trigger then seals root and namespace together.
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100 }, 'ops');
  assert.deepEqual(bus.triggerAllDurableLogSegmentRotation(), {
    rotated: ['root', 't1/orders'],
    root: { rotated: ['root'] },
    namespaces: [{ namespace: 't1', rotated: ['t1/orders'] }],
  });
  await waitForArchived(dir, 'root');
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
  assert.equal(archiveIndex(childDir(dir, 't1'), 't1/orders')[0].seqEnd, 2);
});

test('an unknown topic is skipped silently on every log and writes no empty segment', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  bus.publish('root', 0);
  t1.publish('orders', 0);
  assert.deepEqual(bus.triggerAllDurableLogSegmentRotation('nope'), {
    rotated: [],
    root: { rotated: [] },
    namespaces: [{ namespace: 't1', rotated: [] }],
  });
  assert.equal(segmentFiles(dir, '.jsonl.gz').length, 0);
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').length, 0);
  // The live records are still there for the real trigger.
  assert.deepEqual(bus.triggerAllDurableLogSegmentRotation().rotated, ['root', 't1/orders']);
  await waitForArchived(dir, 'root');
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
});

test('the trigger is audited exactly once: actor and sealed topics per log, never segment names or seqs', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  bus.publish('root', 0);
  bus.publish('root', 1);
  t1.publish('orders', 0);
  bus.triggerAllDurableLogSegmentRotation(undefined, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    topics: ['root', 't1/orders'],
    root: { topics: ['root'] },
    namespaces: [{ namespace: 't1', topics: ['t1/orders'] }],
  });
  assert.equal(JSON.stringify(audit(bus)).includes('seg-1-2'), false);
  assert.equal(JSON.stringify(audit(bus)).includes('seqStart'), false);
  await waitForArchived(dir, 'root');
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
});

test('an immediate second trigger reports empty lists everywhere and mints no second segment', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  bus.publish('root', 0);
  t1.publish('orders', 0);
  assert.deepEqual(bus.triggerAllDurableLogSegmentRotation().rotated, ['root', 't1/orders']);
  assert.deepEqual(bus.triggerAllDurableLogSegmentRotation(), {
    rotated: [],
    root: { rotated: [] },
    namespaces: [{ namespace: 't1', rotated: [] }],
  });
  await waitForArchived(dir, 'root');
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
  assert.equal(archiveIndex(dir, 'root').length, 1);
  assert.equal(archiveIndex(childDir(dir, 't1'), 't1/orders').length, 1);
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    topics: [],
    root: { topics: [] },
    namespaces: [{ namespace: 't1', topics: [] }],
  });
});
