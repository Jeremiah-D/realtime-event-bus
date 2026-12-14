/**
 * Bus-level durable-log segment-chain live verification for every
 * namespace child log at once, without the root log (EB-634):
 * `verifyAllNamespacesDurableLogSegmentChain()` verifies each child
 * log in registration order — the tenant-only counterpart of
 * `verifyAllDurableLogSegmentChain` (EB-628) — returning
 * `{ ok, segments, namespaces }` with `ok` the AND over every child
 * row, `segments` their sum, and issues kept on the row of the log
 * that produced them. The root log is not verified and its segments
 * are not counted. A namespace registered before the durable log
 * was enabled has no child log and is skipped, unlike the
 * single-namespace verify, which refuses it. Read-only and
 * unaudited.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  mkdtempSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import type { NamespaceHandle } from '../src/namespace.ts';

const freshDir = () =>
  mkdtempSync(join(tmpdir(), 'eb-durable-verify-all-namespaces-chain-'));

/** Polls until `cond()` is true or the timeout elapses. */
async function waitFor(cond: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (cond()) return;
    if (Date.now() > deadline) throw new Error('timed out waiting for condition');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

const segmentGzFiles = (dir: string, topic: string): string[] => {
  const prefix = `${encodeURIComponent(topic)}.seg-`;
  return readdirSync(dir).filter((f) => f.startsWith(prefix) && f.endsWith('.jsonl.gz'));
};

const segmentTmpFiles = (dir: string, topic: string): string[] => {
  const prefix = `${encodeURIComponent(topic)}.seg-`;
  return readdirSync(dir).filter((f) => f.startsWith(prefix) && f.endsWith('.jsonl.tmp'));
};

const chainLines = (dir: string): string[] =>
  readFileSync(join(dir, '__segment_chain.jsonl'), 'utf8')
    .split('\n')
    .filter((l) => l.length > 0);

/** Waits until `dir`'s chain manifest holds exactly `segments` lines. */
async function waitForChain(dir: string, segments: number): Promise<void> {
  await waitFor(() => {
    try {
      return chainLines(dir).length === segments;
    } catch {
      return false;
    }
  });
}

/** Archives `segments` 5-record segments on root topic 't' through the bus. */
async function archiveRootSegments(bus: EventBus, dir: string, segments: number): Promise<void> {
  for (let i = 0; i < segments * 5; i++) bus.publish('t', i);
  await waitFor(
    () => segmentTmpFiles(dir, 't').length === 0 && segmentGzFiles(dir, 't').length === segments,
  );
  await waitForChain(dir, segments);
}

/** Archives `segments` 5-record segments on one namespace's 'orders' topic. */
async function archiveChildSegments(
  ns: NamespaceHandle,
  dir: string,
  namespace: string,
  segments: number,
): Promise<void> {
  for (let i = 0; i < segments * 5; i++) ns.publish('orders', i);
  const cdir = childDir(dir, namespace);
  const topic = `${namespace}/orders`;
  await waitFor(
    () =>
      segmentTmpFiles(cdir, topic).length === 0 &&
      segmentGzFiles(cdir, topic).length === segments,
  );
  await waitForChain(cdir, segments);
}

/** Flips one byte of the archived segment so its bytes no longer match the chain digest. */
function corruptSegment(dir: string, gzName: string): void {
  const p = join(dir, gzName);
  const bytes = readFileSync(p);
  assert.ok(bytes.length > 10, 'segment must have content to corrupt');
  bytes[10] = bytes[10] ^ 0xff;
  writeFileSync(p, bytes);
}

/** A bus with a durable log and rotation at 5 records per segment. */
function busWithLog(dir: string): EventBus {
  const bus = new EventBus({ durableLogDir: dir });
  // Rotation fans out to the child logs (EB-566).
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 }, 'ops');
  return bus;
}

describe('durable log segment chain live verification for all namespaces (EB-634)', () => {
  it('clean namespace chains verify ok in registration order, root segments excluded', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    const team = bus.createNamespace('team');
    const other = bus.createNamespace('other');
    await archiveRootSegments(bus, dir, 2);
    await archiveChildSegments(team, dir, 'team', 1);
    await archiveChildSegments(other, dir, 'other', 2);

    // No root row, and the root log's 2 segments are not counted.
    assert.deepEqual(bus.verifyAllNamespacesDurableLogSegmentChain(), {
      ok: true,
      segments: 3,
      namespaces: [
        { namespace: 'team', ok: true, segments: 1, issues: [] },
        { namespace: 'other', ok: true, segments: 2, issues: [] },
      ],
    });
    bus.close();
  });

  it('a rewritten namespace segment pollutes only that row and flips the total ok', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    const team = bus.createNamespace('team');
    const other = bus.createNamespace('other');
    await archiveRootSegments(bus, dir, 1);
    await archiveChildSegments(team, dir, 'team', 1);
    await archiveChildSegments(other, dir, 'other', 1);
    const [gzName] = segmentGzFiles(childDir(dir, 'team'), 'team/orders');
    corruptSegment(childDir(dir, 'team'), gzName);

    const report = bus.verifyAllNamespacesDurableLogSegmentChain();
    assert.equal(report.ok, false);
    assert.equal(report.segments, 2);
    const [teamRow, otherRow] = report.namespaces;
    assert.equal(teamRow.namespace, 'team');
    assert.equal(teamRow.ok, false);
    assert.equal(teamRow.segments, 1);
    assert.equal(teamRow.issues.length, 1);
    assert.equal(teamRow.issues[0].kind, 'hash');
    assert.equal(teamRow.issues[0].path, gzName);
    assert.equal(teamRow.issues[0].topic, 'team/orders');
    assert.equal(teamRow.issues[0].segmentId, '1-5');
    assert.deepEqual(otherRow, { namespace: 'other', ok: true, segments: 1, issues: [] });
    bus.close();
  });

  it('root-log damage does not enter the tenant report', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    const team = bus.createNamespace('team');
    await archiveRootSegments(bus, dir, 1);
    await archiveChildSegments(team, dir, 'team', 1);
    const [rootGz] = segmentGzFiles(dir, 't');
    corruptSegment(dir, rootGz);

    // The root chain really is damaged...
    assert.equal(bus.verifyDurableLogSegmentChain().ok, false);
    // ...but the tenant-only sweep neither sees nor counts it.
    assert.deepEqual(bus.verifyAllNamespacesDurableLogSegmentChain(), {
      ok: true,
      segments: 1,
      namespaces: [{ namespace: 'team', ok: true, segments: 1, issues: [] }],
    });
    bus.close();
  });

  it('a namespace registered before the durable log was enabled is skipped, not refused', async () => {
    const dir = freshDir();
    const bus = new EventBus({});
    const early = bus.createNamespace('early');
    bus.setDurableLog(dir);
    bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 }, 'ops');
    const late = bus.createNamespace('late');
    // `early` has no child log: its topics fell back to the root log,
    // which this tenant-only report deliberately does not cover.
    for (let i = 1; i <= 10; i++) early.publish('orders', i);
    await waitFor(
      () =>
        segmentTmpFiles(dir, 'early/orders').length === 0 &&
        segmentGzFiles(dir, 'early/orders').length === 2,
    );
    await waitForChain(dir, 2);
    await archiveChildSegments(late, dir, 'late', 1);

    // Skipped, not refused — unlike the single-namespace verify.
    assert.throws(() => bus.verifyNamespaceDurableLogSegmentChain('early'), /has no child log/);
    assert.deepEqual(bus.verifyAllNamespacesDurableLogSegmentChain(), {
      ok: true,
      segments: 1,
      namespaces: [{ namespace: 'late', ok: true, segments: 1, issues: [] }],
    });
    bus.close();
  });

  it('a bus without a durable log reports an empty chain and no namespace rows', () => {
    const bus = new EventBus({});
    bus.createNamespace('t1');
    assert.deepEqual(bus.verifyAllNamespacesDurableLogSegmentChain(), {
      ok: true,
      segments: 0,
      namespaces: [],
    });
    bus.close();
  });

  it('a durable log with no namespace child logs reports an empty chain', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    await archiveRootSegments(bus, dir, 1);
    assert.deepEqual(bus.verifyAllNamespacesDurableLogSegmentChain(), {
      ok: true,
      segments: 0,
      namespaces: [],
    });
    bus.close();
  });

  it('segments is the exact sum over every namespace row, empty chains included', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    const a = bus.createNamespace('a');
    const b = bus.createNamespace('b');
    const c = bus.createNamespace('c');
    await archiveRootSegments(bus, dir, 3);
    await archiveChildSegments(a, dir, 'a', 2);
    await archiveChildSegments(b, dir, 'b', 1);
    // c publishes below the rotation budget: a row with an empty chain,
    // the live segment never counted.
    for (let i = 1; i <= 3; i++) c.publish('orders', i);

    const report = bus.verifyAllNamespacesDurableLogSegmentChain();
    assert.equal(report.ok, true);
    assert.equal(report.segments, 3);
    assert.equal(
      report.segments,
      report.namespaces.reduce((sum, row) => sum + row.segments, 0),
    );
    assert.deepEqual(report.namespaces[2], {
      namespace: 'c',
      ok: true,
      segments: 0,
      issues: [],
    });
    bus.close();
  });

  it('rows agree with the single-namespace and whole-log verifies, and verifying writes no audit', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    const team = bus.createNamespace('team');
    const other = bus.createNamespace('other');
    await archiveRootSegments(bus, dir, 2);
    await archiveChildSegments(team, dir, 'team', 1);
    await archiveChildSegments(other, dir, 'other', 1);
    const [gzName] = segmentGzFiles(childDir(dir, 'other'), 'other/orders');
    corruptSegment(childDir(dir, 'other'), gzName);

    const auditBefore = bus.getSubscriptionAudit().length;
    const report = bus.verifyAllNamespacesDurableLogSegmentChain();
    // Read-only: a second call reports the same damage, unaudited.
    assert.deepEqual(bus.verifyAllNamespacesDurableLogSegmentChain(), report);
    assert.equal(bus.getSubscriptionAudit().length, auditBefore);

    for (const row of report.namespaces) {
      const { namespace, ...single } = row;
      assert.deepEqual(single, bus.verifyNamespaceDurableLogSegmentChain(namespace));
    }
    // The tenant rows are exactly the whole-log report's namespace rows.
    assert.deepEqual(report.namespaces, bus.verifyAllDurableLogSegmentChain().namespaces);
    assert.equal(report.ok, false);
    bus.close();
  });
});
