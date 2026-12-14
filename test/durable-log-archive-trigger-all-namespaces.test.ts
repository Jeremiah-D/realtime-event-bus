/**
 * Manual durable-log archive trigger for every namespace's child log
 * at once (EB-632): `triggerAllNamespacesDurableLogArchive(topic?,
 * actor?)` gzips and indexes every pending segment (`*.jsonl.tmp`)
 * — or only one topic's — on each namespace child log in
 * registration order, the all-namespaces fan-out of the namespace
 * trigger (EB-576), audited once as
 * `durable_log_all_namespaces_archive_triggered` with only the
 * counts of archived segments overall and per namespace, never
 * segment names or seqs. Only the child logs archive: the root log
 * is untouched (EB-574 archives it, EB-630 archives root and every
 * namespace together). A namespace registered before the durable
 * log was enabled has no child log and is skipped with no entry,
 * its topics having fallen back to the root log, which the root
 * trigger covers; a child log with no rotation configured is
 * skipped with `skipped: true` rather than aborting the whole
 * pass. A bus with no durable log refuses fail-closed; there is no
 * root-rotation gate, because the root log is not this trigger's
 * to archive.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-all-namespaces-archive-trigger-'));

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
  bus.getSubscriptionAudit({ action: 'durable_log_all_namespaces_archive_triggered' });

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

test('one trigger archives every namespace child log synchronously and leaves the root log untouched', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedSealed(bus, [t1, t2]);
  // Every segment is pending — no timer has had a chance to run.
  assert.equal(segmentFiles(dir, '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(childDir(dir, 't2'), '.jsonl.tmp').length, 1);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogArchive(), {
    archived: ['t1%2Forders.seg-1-2.jsonl.gz', 't2%2Forders.seg-1-2.jsonl.gz'],
    namespaces: [
      { namespace: 't1', archived: ['t1%2Forders.seg-1-2.jsonl.gz'] },
      { namespace: 't2', archived: ['t2%2Forders.seg-1-2.jsonl.gz'] },
    ],
  });
  // Synchronous on the child logs: pending files gone, gz + sidecar + index landed.
  for (const ns of ['t1', 't2']) {
    assert.equal(segmentFiles(childDir(dir, ns), '.jsonl.tmp').length, 0);
    assert.equal(segmentFiles(childDir(dir, ns), '.jsonl.gz').length, 1);
    assert.ok(existsSync(join(childDir(dir, ns), `${ns}%2Forders.seg-1-2.jsonl.gz.sha256`)));
    assert.equal(archiveIndex(childDir(dir, ns), `${ns}/orders`)[0].entries, 2);
  }
  // The root log's pending segment is exactly as the seal left it.
  assert.equal(segmentFiles(dir, '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(dir, '.jsonl.gz').length, 0);
  // The archived records still replay from the child log.
  t1.publish('orders', 2);
  assert.deepEqual(
    childLog(bus, 't1')
      .readSince('t1/orders', 0, { includeArchived: true })
      .map((r) => r.seq),
    [1, 2, 3],
  );
});

test('a topic filter archives only that topic, on whichever child log holds it', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedSealed(bus, [t1, t2]);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogArchive('t1/orders'), {
    archived: ['t1%2Forders.seg-1-2.jsonl.gz'],
    namespaces: [
      { namespace: 't1', archived: ['t1%2Forders.seg-1-2.jsonl.gz'] },
      { namespace: 't2', archived: [] },
    ],
  });
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.tmp').length, 0);
  assert.equal(segmentFiles(childDir(dir, 't2'), '.jsonl.tmp').length, 1);
  // A root topic matches no child log — the root segment stays pending.
  assert.deepEqual(bus.triggerAllNamespacesDurableLogArchive('root'), {
    archived: [],
    namespaces: [
      { namespace: 't1', archived: [] },
      { namespace: 't2', archived: [] },
    ],
  });
  assert.equal(segmentFiles(dir, '.jsonl.tmp').length, 1);
});

test('a namespace registered before the durable log was enabled is skipped with no entry', () => {
  const dir = freshDir();
  const bus = new EventBus({});
  const early = bus.createNamespace('early');
  bus.setDurableLog(dir);
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100 });
  const late = bus.createNamespace('late');
  seedSealed(bus, [early, late]);
  // `early` has no child log and no namespaces entry; its topic fell
  // back to the root log, which this trigger leaves alone.
  assert.deepEqual(bus.triggerAllNamespacesDurableLogArchive(), {
    archived: ['late%2Forders.seg-1-2.jsonl.gz'],
    namespaces: [
      { namespace: 'late', archived: ['late%2Forders.seg-1-2.jsonl.gz'] },
    ],
  });
  assert.equal(segmentFiles(childDir(dir, 'late'), '.jsonl.tmp').length, 0);
  // Root + early fallback segments both still pending for the root trigger.
  assert.equal(segmentFiles(dir, '.jsonl.tmp').length, 2);
  assert.equal(segmentFiles(dir, '.jsonl.gz').length, 0);
});

test('a child log with no rotation configured is skipped with a marker and does not abort the rest', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedSealed(bus, [t1, t2]);
  // No public path leaves one child unconfigured while its siblings
  // are configured (the enable fans out, EB-566); stub the child's
  // rotation view to exercise the defensive skip branch.
  const child = childLog(bus, 't1') as unknown as {
    currentSegmentRotation: () => undefined;
  };
  child.currentSegmentRotation = () => undefined;
  assert.deepEqual(bus.triggerAllNamespacesDurableLogArchive(), {
    archived: ['t2%2Forders.seg-1-2.jsonl.gz'],
    namespaces: [
      { namespace: 't1', archived: [], skipped: true },
      { namespace: 't2', archived: ['t2%2Forders.seg-1-2.jsonl.gz'] },
    ],
  });
  // The skipped tenant's pending segment is untouched.
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').length, 0);
  assert.deepEqual(audit(bus)[0].detail, {
    archived: 1,
    namespaces: [
      { namespace: 't1', archived: 0, skipped: true },
      { namespace: 't2', archived: 1 },
    ],
  });
});

test('a bus with no namespaces records an empty result and still audits', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  seedSealed(bus, []);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogArchive(), {
    archived: [],
    namespaces: [],
  });
  assert.equal(segmentFiles(dir, '.jsonl.tmp').length, 1);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { archived: 0, namespaces: [] });
});

test('an unknown topic is skipped silently on every child log and archives nothing', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  seedSealed(bus, [t1]);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogArchive('nope'), {
    archived: [],
    namespaces: [{ namespace: 't1', archived: [] }],
  });
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.tmp').length, 1);
  // The skip was harmless: the real trigger still archives afterwards.
  assert.deepEqual(bus.triggerAllNamespacesDurableLogArchive().archived, [
    't1%2Forders.seg-1-2.jsonl.gz',
  ]);
});

test('bus without a durable log refuses; a bad actor refuses; an empty or non-string topic refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerAllNamespacesDurableLogArchive(),
    /requires EventBusOptions.durableLogDir/,
  );
  const logged = rotationBus();
  logged.createNamespace('t1');
  assert.throws(() => logged.triggerAllNamespacesDurableLogArchive(undefined, ''), RangeError);
  assert.throws(() => logged.triggerAllNamespacesDurableLogArchive('', 'ops'), /non-empty string/);
  assert.throws(
    () => logged.triggerAllNamespacesDurableLogArchive(42 as never),
    /non-empty string/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('the trigger is audited exactly once: actor and archived counts per namespace, never segment names or seqs; a second trigger reports empty lists', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedSealed(bus, [t1, t2]);
  bus.triggerAllNamespacesDurableLogArchive(undefined, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    archived: 2,
    namespaces: [
      { namespace: 't1', archived: 1 },
      { namespace: 't2', archived: 1 },
    ],
  });
  // A segment name or a seq range must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes('seg-1-2'), false);
  assert.equal(JSON.stringify(audit(bus)).includes('seqStart'), false);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogArchive(), {
    archived: [],
    namespaces: [
      { namespace: 't1', archived: [] },
      { namespace: 't2', archived: [] },
    ],
  });
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    archived: 0,
    namespaces: [
      { namespace: 't1', archived: 0 },
      { namespace: 't2', archived: 0 },
    ],
  });
});
