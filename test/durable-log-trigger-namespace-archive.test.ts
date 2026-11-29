/**
 * Manual durable-log archive trigger for namespace child logs (EB-576),
 * the namespace twin of `triggerDurableLogArchive` (EB-574).
 *
 * `triggerNamespaceDurableLogArchive(namespace, topic?, actor?)` gzips
 * and indexes every pending segment (`*.jsonl.tmp`) of one topic — or
 * of every topic with pending segments in that namespace when no topic
 * is given — at once, so an operator can confirm a namespaced topic's
 * sealed segments are archived (gzip + sidecar + index + chain
 * manifest) inside a maintenance window instead of waiting for the
 * next background archive tick. It runs the child log's archive loop
 * directly: the same `archiveOne` per segment, the same crash-safe
 * ordering — and it never offloads, so the remote push stays with
 * `triggerDurableLogOffload` (EB-570). This closes the middle step of
 * the rotate → archive → offload chain inside the namespace: after
 * `triggerNamespaceDurableLogSegmentRotation` (EB-575) seals a segment,
 * this trigger archives it. Only that namespace's child log archives —
 * the root log and every other namespace's child log keep their pending
 * segments. The trigger is audited as
 * `durable_log_namespace_archive_triggered` (`{ namespace, archived }`
 * — only the namespace and the count, never segment names or seqs). An
 * empty or unknown topic is silently skipped (it archives nothing), and
 * a second trigger right after the first reports an empty list. A bus
 * with no durable log, an unknown namespace, a namespace registered
 * before the durable log was enabled (it has no child log), or a child
 * log with no rotation configured refuses fail-closed — enable rotation
 * live with `setDurableLogSegmentRotation` (EB-566) first.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-ns-archive-trigger-'));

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

/** The child log's archive index entries for one topic, in index order. */
const childArchiveIndex = (dir: string, namespace: string, topic: string) => {
  const indexPath = join(childDir(dir, namespace), '__archive_index.jsonl');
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
  bus.getSubscriptionAudit({ action: 'durable_log_namespace_archive_triggered' });

/** The child log object of one namespace. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

/** The bus's root durable log (private field, reached the way the other durable-log revision tests reach it). */
const logOf = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog;

test('a rotation followed by the trigger archives synchronously: tmp gone, gz + sidecar + index land, and archived lists the segment path', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const ns = bus.createNamespace('t1');
  ns.publish('orders', 0);
  ns.publish('orders', 1);
  ns.publish('orders', 2);
  assert.deepEqual(bus.triggerNamespaceDurableLogSegmentRotation('t1', 't1/orders'), {
    rotated: ['t1/orders'],
  });
  // The segment is pending — no timer has had a chance to run.
  const cdir = childDir(dir, 't1');
  assert.equal(segmentFiles(cdir, '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(cdir, '.jsonl.gz').length, 0);
  const result = bus.triggerNamespaceDurableLogArchive('t1', 't1/orders');
  assert.deepEqual(result, { archived: ['t1%2Forders.seg-1-3.jsonl.gz'] });
  // Synchronous: the pending file is gone and the archive is complete.
  assert.equal(segmentFiles(cdir, '.jsonl.tmp').length, 0);
  assert.equal(segmentFiles(cdir, '.jsonl.gz').length, 1);
  assert.ok(existsSync(join(cdir, 't1%2Forders.seg-1-3.jsonl.gz')));
  assert.ok(existsSync(join(cdir, 't1%2Forders.seg-1-3.jsonl.gz.sha256')));
  const entries = childArchiveIndex(dir, 't1', 't1/orders');
  assert.equal(entries.length, 1);
  assert.equal(entries[0].topic, 't1/orders');
  assert.equal(entries[0].seqStart, 1);
  assert.equal(entries[0].seqEnd, 3);
  assert.equal(entries[0].entries, 3);
  // The archived records still replay, merged ahead of the live ones.
  ns.publish('orders', 3);
  assert.deepEqual(
    childLog(bus, 't1')
      .readSince('t1/orders', 0, { includeArchived: true })
      .map((r) => r.seq),
    [1, 2, 3, 4],
  );
});

test('a trigger with no topic archives every pending segment in that namespace', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const ns = bus.createNamespace('t1');
  ns.publish('a', 0);
  ns.publish('a', 1);
  ns.publish('b', 0);
  ns.publish('b', 1);
  ns.publish('b', 2);
  assert.deepEqual(bus.triggerNamespaceDurableLogSegmentRotation('t1'), {
    rotated: ['t1/a', 't1/b'],
  });
  const result = bus.triggerNamespaceDurableLogArchive('t1');
  assert.deepEqual([...result.archived].sort(), [
    't1%2Fa.seg-1-2.jsonl.gz',
    't1%2Fb.seg-1-3.jsonl.gz',
  ]);
  const cdir = childDir(dir, 't1');
  assert.equal(segmentFiles(cdir, '.jsonl.tmp').length, 0);
  assert.equal(segmentFiles(cdir, '.jsonl.gz').length, 2);
  assert.equal(childArchiveIndex(dir, 't1', 't1/a')[0].seqEnd, 2);
  assert.equal(childArchiveIndex(dir, 't1', 't1/b')[0].seqEnd, 3);
});

test('a topic filter archives only that topic; the other topic stays pending until its own trigger', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const ns = bus.createNamespace('t1');
  ns.publish('a', 0);
  ns.publish('a', 1);
  ns.publish('b', 0);
  ns.publish('b', 1);
  ns.publish('b', 2);
  assert.deepEqual(bus.triggerNamespaceDurableLogSegmentRotation('t1'), {
    rotated: ['t1/a', 't1/b'],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1', 't1/a'), {
    archived: ['t1%2Fa.seg-1-2.jsonl.gz'],
  });
  // Only `a` moved: `b` is still pending, nothing of `b` archived.
  const cdir = childDir(dir, 't1');
  assert.equal(segmentFiles(cdir, '.jsonl.tmp').length, 1);
  assert.ok(segmentFiles(cdir, '.jsonl.tmp')[0].startsWith('t1%2Fb.seg-'));
  assert.equal(childArchiveIndex(dir, 't1', 't1/b').length, 0);
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1', 't1/b'), {
    archived: ['t1%2Fb.seg-1-3.jsonl.gz'],
  });
  assert.equal(segmentFiles(cdir, '.jsonl.tmp').length, 0);
  assert.equal(childArchiveIndex(dir, 't1', 't1/b')[0].seqEnd, 3);
});

test('an unknown topic is skipped silently and leaves the pending segment untouched', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const ns = bus.createNamespace('t1');
  ns.publish('orders', 0);
  ns.publish('orders', 1);
  assert.deepEqual(bus.triggerNamespaceDurableLogSegmentRotation('t1', 't1/orders'), {
    rotated: ['t1/orders'],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1', 'nope'), {
    archived: [],
  });
  // A relative name is an unknown topic to the child log, which keys
  // topics as `<namespace>/<topic>` — it skips silently too.
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1', 'orders'), {
    archived: [],
  });
  // Nothing was archived for the skipped topics, and the real pending
  // segment is still waiting.
  const cdir = childDir(dir, 't1');
  assert.equal(segmentFiles(cdir, '.jsonl.tmp').length, 1);
  assert.equal(segmentFiles(cdir, '.jsonl.gz').length, 0);
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1'), {
    archived: ['t1%2Forders.seg-1-2.jsonl.gz'],
  });
});

test('bus without a durable log refuses; a bad actor refuses; an empty or non-string topic refuses; an invalid or unknown namespace refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerNamespaceDurableLogArchive('t1'),
    /requires EventBusOptions.durableLogDir/,
  );
  const dir = freshDir();
  const logged = rotationBus(dir);
  logged.createNamespace('t1');
  assert.throws(
    () => logged.triggerNamespaceDurableLogArchive('t1', 't1/orders', ''),
    RangeError,
  );
  assert.throws(
    () => logged.triggerNamespaceDurableLogArchive('t1', '', 'ops'),
    /non-empty string/,
  );
  assert.throws(
    () => logged.triggerNamespaceDurableLogArchive('t1', 42 as never),
    /non-empty string/,
  );
  assert.throws(
    () => logged.triggerNamespaceDurableLogArchive('', 't1/orders'),
    /non-empty string/,
  );
  assert.throws(
    () => logged.triggerNamespaceDurableLogArchive('t1/x', 't1/orders'),
    /must not contain "\/"/,
  );
  assert.throws(
    () => logged.triggerNamespaceDurableLogArchive('nope', 'nope/orders'),
    /unknown namespace/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('bus without rotation refuses, and enabling rotation live unlocks the namespace trigger', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const ns = bus.createNamespace('t1');
  ns.publish('orders', 0);
  ns.publish('orders', 1);
  assert.throws(
    () => bus.triggerNamespaceDurableLogArchive('t1', 't1/orders'),
    /durableLogSegmentRotation/,
  );
  assert.equal(audit(bus).length, 0);
  // EB-566: the enable fans out to the child logs, so a namespace
  // registered before the enable gains rotation with it — and the
  // stored history seeds the first segment's identity, so the trigger
  // seals and archives the real range instead of stamping seq 0.
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100 }, 'ops');
  assert.deepEqual(bus.triggerNamespaceDurableLogSegmentRotation('t1', 't1/orders'), {
    rotated: ['t1/orders'],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1', 't1/orders'), {
    archived: ['t1%2Forders.seg-1-2.jsonl.gz'],
  });
  assert.equal(childArchiveIndex(dir, 't1', 't1/orders')[0].seqStart, 1);
  assert.equal(childArchiveIndex(dir, 't1', 't1/orders')[0].seqEnd, 2);
});

test('a namespace registered before the durable log was enabled has no child log and refuses, while its topics still archive via the root trigger', () => {
  const dir = freshDir();
  const bus = new EventBus({});
  const ns = bus.createNamespace('t1');
  bus.setDurableLog(dir);
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 100 });
  ns.publish('orders', 0);
  ns.publish('orders', 1);
  assert.throws(
    () => bus.triggerNamespaceDurableLogArchive('t1', 't1/orders'),
    /has no child log/,
  );
  assert.equal(audit(bus).length, 0);
  // The namespace's topics fell back to the root log, which the root
  // trigger already covers — archive them there instead.
  assert.deepEqual(bus.triggerDurableLogSegmentRotation('t1/orders'), {
    rotated: ['t1/orders'],
  });
  assert.deepEqual(bus.triggerDurableLogArchive('t1/orders'), {
    archived: ['t1%2Forders.seg-1-2.jsonl.gz'],
  });
  assert.deepEqual(
    logOf(bus)
      .readSince('t1/orders', 0, { includeArchived: true })
      .map((r) => r.seq),
    [1, 2],
  );
});

test('the root log and other namespace child logs are untouched', async () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const ns1 = bus.createNamespace('t1');
  const ns2 = bus.createNamespace('t2');
  bus.publish('root', 0);
  ns1.publish('orders', 0);
  ns1.publish('orders', 1);
  ns2.publish('orders', 0);
  assert.deepEqual(bus.triggerNamespaceDurableLogSegmentRotation('t1', 't1/orders'), {
    rotated: ['t1/orders'],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1', 't1/orders'), {
    archived: ['t1%2Forders.seg-1-2.jsonl.gz'],
  });
  // The root topic and the other namespace's topic still hold their
  // live records — nothing was archived outside t1.
  assert.deepEqual(
    logOf(bus)
      .readSince('root', 0)
      .map((r) => r.payload),
    [0],
  );
  assert.deepEqual(
    childLog(bus, 't2')
      .readSince('t2/orders', 0)
      .map((r) => r.payload),
    [0],
  );
  assert.equal(childArchiveIndex(dir, 't2', 't2/orders').length, 0);
  assert.equal(segmentFiles(childDir(dir, 't2'), '.jsonl.gz').length, 0);
  const rootIndexPath = join(dir, '__archive_index.jsonl');
  assert.equal(existsSync(rootIndexPath) ? readFileSync(rootIndexPath, 'utf8').trim().length : 0, 0);
});

test('the trigger is audited exactly: actor, namespace and archived count, never segment names or seqs', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const ns = bus.createNamespace('t1');
  ns.publish('orders', 0);
  ns.publish('orders', 1);
  assert.deepEqual(bus.triggerNamespaceDurableLogSegmentRotation('t1', 't1/orders'), {
    rotated: ['t1/orders'],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1', 't1/orders', 'ops-oncall'), {
    archived: ['t1%2Forders.seg-1-2.jsonl.gz'],
  });
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, { namespace: 't1', archived: 1 });
  // A segment name or a seq range must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes('seg-1-2'), false);
  assert.equal(JSON.stringify(audit(bus)).includes('seqStart'), false);
  // A second trigger right after the first is audited with a zero count.
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1', 't1/orders', 'ops-oncall'), {
    archived: [],
  });
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, { namespace: 't1', archived: 0 });
});

test('no pending segments and an immediate second trigger both report an empty list and mint no second segment', () => {
  const dir = freshDir();
  const bus = rotationBus(dir);
  const ns = bus.createNamespace('t1');
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1'), { archived: [] });
  ns.publish('orders', 0);
  ns.publish('orders', 1);
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1'), { archived: [] });
  assert.deepEqual(bus.triggerNamespaceDurableLogSegmentRotation('t1', 't1/orders'), {
    rotated: ['t1/orders'],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1'), {
    archived: ['t1%2Forders.seg-1-2.jsonl.gz'],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1', 't1/orders'), {
    archived: [],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogArchive('t1'), { archived: [] });
  assert.equal(childArchiveIndex(dir, 't1', 't1/orders').length, 1);
  assert.equal(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').length, 1);
});
