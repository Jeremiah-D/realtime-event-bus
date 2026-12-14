/**
 * Manual durable-log segment-rotation trigger for every namespace's
 * child log at once (EB-633):
 * `triggerAllNamespacesDurableLogSegmentRotation(topic?, actor?)`
 * seals the live segment of one topic — or of every topic with live
 * records when no topic is given — on each namespace child log in
 * registration order, the all-namespaces fan-out of the namespace
 * trigger (EB-575), audited once as
 * `durable_log_all_namespaces_segment_rotation_triggered` with the
 * sealed topics overall and per namespace, never segment names or
 * seqs. Only the child logs seal: the root log is untouched (EB-572
 * seals it, EB-627 seals root and every namespace together), and
 * there is no root-rotation gate, because the root log is not this
 * trigger's to seal. A namespace registered before the durable log
 * was enabled has no child log and is skipped with no entry, its
 * topics having fallen back to the root log, which the root trigger
 * covers; a child log with no rotation configured is skipped with
 * `skipped: true` rather than aborting the whole seal. A bus with
 * no durable log refuses fail-closed.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-all-namespaces-rotation-trigger-'));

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
  bus.getSubscriptionAudit({
    action: 'durable_log_all_namespaces_segment_rotation_triggered',
  });

/** One namespace's child log object. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

test('one trigger seals every namespace child log and leaves the root log untouched', async () => {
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
  assert.deepEqual(bus.triggerAllNamespacesDurableLogSegmentRotation(), {
    rotated: ['t1/orders', 't2/orders'],
    namespaces: [
      { namespace: 't1', rotated: ['t1/orders'] },
      { namespace: 't2', rotated: ['t2/orders'] },
    ],
  });
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
  await waitForArchived(childDir(dir, 't2'), 't2/orders');
  assert.equal(archiveIndex(childDir(dir, 't1'), 't1/orders')[0].seqStart, 1);
  assert.equal(archiveIndex(childDir(dir, 't1'), 't1/orders')[0].seqEnd, 3);
  assert.equal(archiveIndex(childDir(dir, 't2'), 't2/orders')[0].seqEnd, 1);
  // The root log's live segment is exactly as publishing left it:
  // nothing sealed, and the root trigger still seals it afterwards.
  assert.equal(archiveIndex(dir, 'root').length, 0);
  assert.deepEqual(bus.triggerDurableLogSegmentRotation(), { rotated: ['root'] });
  await waitForArchived(dir, 'root');
  assert.equal(archiveIndex(dir, 'root')[0].seqEnd, 2);
});

test('a topic filter seals only that topic, on whichever child log holds it', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  bus.publish('root', 0);
  t1.publish('orders', 0);
  t2.publish('orders', 0);
  // A namespaced topic matches only its own child log; the sibling
  // namespace seals nothing for it and the root log is not consulted.
  assert.deepEqual(bus.triggerAllNamespacesDurableLogSegmentRotation('t1/orders'), {
    rotated: ['t1/orders'],
    namespaces: [
      { namespace: 't1', rotated: ['t1/orders'] },
      { namespace: 't2', rotated: [] },
    ],
  });
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
  assert.equal(archiveIndex(childDir(dir, 't2'), 't2/orders').length, 0);
  // A root topic matches no child log — the root segment stays live.
  assert.deepEqual(bus.triggerAllNamespacesDurableLogSegmentRotation('root'), {
    rotated: [],
    namespaces: [
      { namespace: 't1', rotated: [] },
      { namespace: 't2', rotated: [] },
    ],
  });
  assert.equal(archiveIndex(dir, 'root').length, 0);
});

test('a namespace registered before the durable log was enabled is skipped with no entry', async () => {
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
  // `early` has no child log and no namespaces entry; its topic fell
  // back to the root log, which this trigger leaves alone.
  assert.deepEqual(bus.triggerAllNamespacesDurableLogSegmentRotation(), {
    rotated: ['late/orders'],
    namespaces: [{ namespace: 'late', rotated: ['late/orders'] }],
  });
  await waitForArchived(childDir(dir, 'late'), 'late/orders');
  assert.equal(archiveIndex(dir, 'early/orders').length, 0);
  assert.equal(archiveIndex(dir, 'root').length, 0);
});

test('a child log with no rotation configured is skipped with a marker and does not abort the rest', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  bus.publish('root', 0);
  t1.publish('orders', 0);
  t2.publish('orders', 0);
  // No public path leaves one child unconfigured while its siblings
  // are configured (the enable fans out, EB-566); stub the child's
  // rotation view to exercise the defensive skip branch.
  const child = childLog(bus, 't1') as unknown as {
    currentSegmentRotation: () => undefined;
  };
  child.currentSegmentRotation = () => undefined;
  assert.deepEqual(bus.triggerAllNamespacesDurableLogSegmentRotation(), {
    rotated: ['t2/orders'],
    namespaces: [
      { namespace: 't1', rotated: [], skipped: true },
      { namespace: 't2', rotated: ['t2/orders'] },
    ],
  });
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
    topics: ['t2/orders'],
    namespaces: [
      { namespace: 't1', topics: [], skipped: true },
      { namespace: 't2', topics: ['t2/orders'] },
    ],
  });
});

test('no root-rotation gate: an unconfigured root does not refuse the tenant seal', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  bus.publish('root', 0);
  t1.publish('orders', 0);
  t1.publish('orders', 1);
  // No public path leaves the root unconfigured while a child is
  // configured (the enable fans out, EB-566); stub the root's
  // rotation view to prove this trigger never consults it — unlike
  // the all-log trigger (EB-627), which refuses in this state.
  const root = (bus as unknown as { durableLog: DurableTopicLog }).durableLog as unknown as {
    currentSegmentRotation: () => undefined;
  };
  root.currentSegmentRotation = () => undefined;
  assert.deepEqual(bus.triggerAllNamespacesDurableLogSegmentRotation(), {
    rotated: ['t1/orders'],
    namespaces: [{ namespace: 't1', rotated: ['t1/orders'] }],
  });
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
  assert.equal(archiveIndex(childDir(dir, 't1'), 't1/orders')[0].seqEnd, 2);
  assert.equal(archiveIndex(dir, 'root').length, 0);
});

test('a bus with no namespaces records an empty result and still audits', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  bus.publish('root', 0);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogSegmentRotation(), {
    rotated: [],
    namespaces: [],
  });
  assert.equal(archiveIndex(dir, 'root').length, 0);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { topics: [], namespaces: [] });
});

test('an unknown topic is skipped silently on every child log and writes no empty segment', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  bus.publish('root', 0);
  t1.publish('orders', 0);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogSegmentRotation('nope'), {
    rotated: [],
    namespaces: [{ namespace: 't1', rotated: [] }],
  });
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').length, 0);
  // The live records are still there for the real trigger.
  assert.deepEqual(bus.triggerAllNamespacesDurableLogSegmentRotation().rotated, [
    't1/orders',
  ]);
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
});

test('bus without a durable log refuses; a bad actor refuses; an empty or non-string topic refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerAllNamespacesDurableLogSegmentRotation(),
    /requires EventBusOptions.durableLogDir/,
  );
  const logged = rotationBus();
  logged.createNamespace('t1');
  assert.throws(
    () => logged.triggerAllNamespacesDurableLogSegmentRotation(undefined, ''),
    RangeError,
  );
  assert.throws(
    () => logged.triggerAllNamespacesDurableLogSegmentRotation('', 'ops'),
    /non-empty string/,
  );
  assert.throws(
    () => logged.triggerAllNamespacesDurableLogSegmentRotation(42 as never),
    /non-empty string/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('the trigger is audited exactly once: actor and sealed topics per namespace, never segment names or seqs; a second trigger reports empty lists', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  bus.publish('root', 0);
  bus.publish('root', 1);
  t1.publish('orders', 0);
  t2.publish('orders', 0);
  bus.triggerAllNamespacesDurableLogSegmentRotation(undefined, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    topics: ['t1/orders', 't2/orders'],
    namespaces: [
      { namespace: 't1', topics: ['t1/orders'] },
      { namespace: 't2', topics: ['t2/orders'] },
    ],
  });
  // A segment name or a seq range must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes('seg-1-2'), false);
  assert.equal(JSON.stringify(audit(bus)).includes('seqStart'), false);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogSegmentRotation(), {
    rotated: [],
    namespaces: [
      { namespace: 't1', rotated: [] },
      { namespace: 't2', rotated: [] },
    ],
  });
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    topics: [],
    namespaces: [
      { namespace: 't1', topics: [] },
      { namespace: 't2', topics: [] },
    ],
  });
  await waitForArchived(childDir(dir, 't1'), 't1/orders');
  await waitForArchived(childDir(dir, 't2'), 't2/orders');
  assert.equal(archiveIndex(childDir(dir, 't1'), 't1/orders').length, 1);
  assert.equal(archiveIndex(childDir(dir, 't2'), 't2/orders').length, 1);
  assert.equal(archiveIndex(dir, 'root').length, 0);
});
