/**
 * Manual durable-log archive trigger for the whole log at once
 * (EB-630): `triggerAllDurableLogArchive(topic?, actor?)` gzips and
 * indexes every pending segment (`*.jsonl.tmp`) — or only one
 * topic's — on the root log first, then on each namespace child log
 * in registration order, the one-call combination of the root
 * trigger (EB-574) and the namespace trigger (EB-576), audited once
 * as `durable_log_all_archive_triggered` with only the counts of
 * archived segments overall and per log, never segment names or
 * seqs. A namespace registered before the durable log was enabled
 * has no child log and is skipped, its topics having fallen back to
 * the root log, which the root pass already covers; a child log
 * with no rotation configured is skipped with `skipped: true`
 * rather than aborting the whole pass. A bus with no durable log,
 * or a root log with no rotation configured, refuses fail-closed —
 * enable rotation live with `setDurableLogSegmentRotation` (EB-566)
 * first.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-all-archive-trigger-'));

const segmentFiles = (dir: string, ext: '.jsonl.gz' | '.jsonl.tmp') =>
  existsSync(dir) ? readdirSync(dir).filter((f) => f.endsWith(ext)) : [];

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

/** The archive index entries for one topic in one log directory. */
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
  bus.getSubscriptionAudit({ action: 'durable_log_all_archive_triggered' });

/** One namespace's child log object. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

/** Publishes two records to the root topic and to each namespace's orders topic, then seals every log. */
function seedSealed(bus: EventBus, namespaces: { publish: (topic: string, payload: unknown) => unknown }[]): void {
  bus.publish('root', 0);
  bus.publish('root', 1);
  for (const ns of namespaces) {
    ns.publish('orders', 0);
    ns.publish('orders', 1);
  }
  bus.triggerAllDurableLogSegmentRotation();
}

test('one trigger archives the root log and every namespace child log synchronously', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedSealed(bus, [t1, t2]);
  // Every segment is pending — no timer has had a chance to run.
  assert.equal(segmentFiles(dir, '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(childDir(dir, 't2'), '.jsonl.tmp').length, 1);
  assert.deepEqual(bus.triggerAllDurableLogArchive(), {
    archived: [
      'root.seg-1-2.jsonl.gz',
      't1%2Forders.seg-1-2.jsonl.gz',
      't2%2Forders.seg-1-2.jsonl.gz',
    ],
    root: { archived: ['root.seg-1-2.jsonl.gz'] },
    namespaces: [
      { namespace: 't1', archived: ['t1%2Forders.seg-1-2.jsonl.gz'] },
      { namespace: 't2', archived: ['t2%2Forders.seg-1-2.jsonl.gz'] },
    ],
  });
  // Synchronous everywhere: pending files gone, gz + sidecar + index landed.
  for (const logDir of [dir, childDir(dir, 't1'), childDir(dir, 't2')]) {
    assert.equal(segmentFiles(logDir, '.jsonl.tmp').length, 0);
    assert.equal(segmentFiles(logDir, '.jsonl.gz').length, 1);
  }
  assert.ok(existsSync(join(dir, 'root.seg-1-2.jsonl.gz.sha256')));
  assert.equal(archiveIndex(dir, 'root')[0].seqEnd, 2);
  assert.equal(archiveIndex(childDir(dir, 't1'), 't1/orders')[0].entries, 2);
  assert.equal(archiveIndex(childDir(dir, 't2'), 't2/orders')[0].entries, 2);
  // The archived records still replay from the child log.
  t1.publish('orders', 2);
  assert.deepEqual(
    childLog(bus, 't1')
      .readSince('t1/orders', 0, { includeArchived: true })
      .map((r) => r.seq),
    [1, 2, 3],
  );
});

test('a topic filter archives only that topic, on whichever log holds it', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedSealed(bus, [t1, t2]);
  // A namespaced topic matches only its own child log; the root log
  // and the sibling namespace archive nothing for it.
  assert.deepEqual(bus.triggerAllDurableLogArchive('t1/orders'), {
    archived: ['t1%2Forders.seg-1-2.jsonl.gz'],
    root: { archived: [] },
    namespaces: [
      { namespace: 't1', archived: ['t1%2Forders.seg-1-2.jsonl.gz'] },
      { namespace: 't2', archived: [] },
    ],
  });
  assert.equal(segmentFiles(dir, '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.tmp').length, 0);
  assert.equal(segmentFiles(childDir(dir, 't2'), '.jsonl.tmp').length, 1);
  // A root topic matches only the root log.
  assert.deepEqual(bus.triggerAllDurableLogArchive('root'), {
    archived: ['root.seg-1-2.jsonl.gz'],
    root: { archived: ['root.seg-1-2.jsonl.gz'] },
    namespaces: [
      { namespace: 't1', archived: [] },
      { namespace: 't2', archived: [] },
    ],
  });
  assert.equal(segmentFiles(childDir(dir, 't2'), '.jsonl.tmp').length, 1);
});

test('a namespace registered before the durable log was enabled is skipped and covered by the root pass', () => {
  const dir = freshDir();
  const bus = new EventBus({});
  const early = bus.createNamespace('early');
  bus.setDurableLog(dir);
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100 });
  const late = bus.createNamespace('late');
  seedSealed(bus, [early, late]);
  const result = bus.triggerAllDurableLogArchive();
  // `early` has no child log and no namespaces entry; its topic fell
  // back to the root log and archives in the root pass instead.
  assert.deepEqual([...result.root.archived].sort(), [
    'early%2Forders.seg-1-2.jsonl.gz',
    'root.seg-1-2.jsonl.gz',
  ]);
  assert.deepEqual(result.namespaces, [
    { namespace: 'late', archived: ['late%2Forders.seg-1-2.jsonl.gz'] },
  ]);
  assert.equal(result.archived.length, 3);
  assert.equal(segmentFiles(dir, '.jsonl.tmp').length, 0);
  assert.equal(segmentFiles(childDir(dir, 'late'), '.jsonl.tmp').length, 0);
  assert.equal(archiveIndex(dir, 'early/orders')[0].seqEnd, 2);
});

test('a child log with no rotation configured is skipped with a marker and does not abort the rest', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedSealed(bus, [t1, t2]);
  // No public path leaves one child unconfigured while the root is
  // configured (the enable fans out, EB-566); stub the child's
  // rotation view to exercise the defensive skip branch.
  const child = childLog(bus, 't1') as unknown as {
    currentSegmentRotation: () => undefined;
  };
  child.currentSegmentRotation = () => undefined;
  assert.deepEqual(bus.triggerAllDurableLogArchive(), {
    archived: ['root.seg-1-2.jsonl.gz', 't2%2Forders.seg-1-2.jsonl.gz'],
    root: { archived: ['root.seg-1-2.jsonl.gz'] },
    namespaces: [
      { namespace: 't1', archived: [], skipped: true },
      { namespace: 't2', archived: ['t2%2Forders.seg-1-2.jsonl.gz'] },
    ],
  });
  // The skipped tenant's pending segment is untouched.
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').length, 0);
  assert.deepEqual(audit(bus)[0].detail, {
    archived: 2,
    root: { archived: 1 },
    namespaces: [
      { namespace: 't1', archived: 0, skipped: true },
      { namespace: 't2', archived: 1 },
    ],
  });
});

test('a bus with no namespaces still runs the root pass with an empty namespaces list', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  seedSealed(bus, []);
  assert.deepEqual(bus.triggerAllDurableLogArchive(), {
    archived: ['root.seg-1-2.jsonl.gz'],
    root: { archived: ['root.seg-1-2.jsonl.gz'] },
    namespaces: [],
  });
  assert.deepEqual(audit(bus)[0].detail, {
    archived: 1,
    root: { archived: 1 },
    namespaces: [],
  });
});

test('an unknown topic is skipped silently on every log and archives nothing', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  seedSealed(bus, [t1]);
  assert.deepEqual(bus.triggerAllDurableLogArchive('nope'), {
    archived: [],
    root: { archived: [] },
    namespaces: [{ namespace: 't1', archived: [] }],
  });
  assert.equal(segmentFiles(dir, '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.tmp').length, 1);
  // The skip was harmless: the real trigger still archives afterwards.
  assert.deepEqual(bus.triggerAllDurableLogArchive().archived, [
    'root.seg-1-2.jsonl.gz',
    't1%2Forders.seg-1-2.jsonl.gz',
  ]);
});

test('bus without a durable log refuses; a bad actor refuses; an empty or non-string topic refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerAllDurableLogArchive(),
    /requires EventBusOptions.durableLogDir/,
  );
  const logged = rotationBus();
  logged.createNamespace('t1');
  assert.throws(() => logged.triggerAllDurableLogArchive(undefined, ''), RangeError);
  assert.throws(() => logged.triggerAllDurableLogArchive('', 'ops'), /non-empty string/);
  assert.throws(
    () => logged.triggerAllDurableLogArchive(42 as never),
    /non-empty string/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('root log without rotation refuses fail-closed, and enabling rotation live unlocks the all-log trigger', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  bus.publish('root', 0);
  bus.publish('root', 1);
  t1.publish('orders', 0);
  t1.publish('orders', 1);
  assert.throws(() => bus.triggerAllDurableLogArchive(), /durableLogSegmentRotation/);
  assert.equal(audit(bus).length, 0);
  // EB-566: the enable fans out to the child logs, so one all-log
  // seal plus one all-log archive then covers every tenant.
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100 }, 'ops');
  bus.triggerAllDurableLogSegmentRotation();
  assert.deepEqual(bus.triggerAllDurableLogArchive().archived, [
    'root.seg-1-2.jsonl.gz',
    't1%2Forders.seg-1-2.jsonl.gz',
  ]);
});

test('the trigger is audited exactly once: actor and archived counts per log, never segment names or seqs; a second trigger reports empty lists', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  seedSealed(bus, [t1]);
  bus.triggerAllDurableLogArchive(undefined, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    archived: 2,
    root: { archived: 1 },
    namespaces: [{ namespace: 't1', archived: 1 }],
  });
  // A segment name or a seq range must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes('seg-1-2'), false);
  assert.equal(JSON.stringify(audit(bus)).includes('seqStart'), false);
  assert.deepEqual(bus.triggerAllDurableLogArchive(), {
    archived: [],
    root: { archived: [] },
    namespaces: [{ namespace: 't1', archived: [] }],
  });
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    archived: 0,
    root: { archived: 0 },
    namespaces: [{ namespace: 't1', archived: 0 }],
  });
});
