/**
 * Bus-level durable-log segment-chain live verification for the whole
 * log at once (EB-628): `verifyAllDurableLogSegmentChain()` verifies
 * the root log first, then each namespace child log in registration
 * order — the one-call combination of `verifyDurableLogSegmentChain`
 * (EB-569) and `verifyNamespaceDurableLogSegmentChain` (EB-578) —
 * returning `{ ok, segments, root, namespaces }` with `ok` the AND
 * over every row, `segments` their sum, and issues kept on the row of
 * the log that produced them. A namespace registered before the
 * durable log was enabled has no child log and is skipped (its topics
 * fell back to the root log, which the root row covers), unlike the
 * single-namespace verify, which refuses it. Read-only and unaudited.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { gzipSync } from 'node:zlib';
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

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-durable-verify-all-chain-'));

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

describe('durable log segment chain live verification for the whole log (EB-628)', () => {
  it('clean root and namespace chains verify ok in one report, namespaces in registration order', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    const team = bus.createNamespace('team');
    const other = bus.createNamespace('other');
    await archiveRootSegments(bus, dir, 2);
    await archiveChildSegments(team, dir, 'team', 1);
    await archiveChildSegments(other, dir, 'other', 2);

    assert.deepEqual(bus.verifyAllDurableLogSegmentChain(), {
      ok: true,
      segments: 5,
      root: { ok: true, segments: 2, issues: [] },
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

    const report = bus.verifyAllDurableLogSegmentChain();
    assert.equal(report.ok, false);
    assert.equal(report.segments, 3);
    assert.deepEqual(report.root, { ok: true, segments: 1, issues: [] });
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

  it('a rewritten root segment is located on the root row, namespace rows stay clean', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    const team = bus.createNamespace('team');
    await archiveRootSegments(bus, dir, 1);
    await archiveChildSegments(team, dir, 'team', 1);
    const [rootGz] = segmentGzFiles(dir, 't');
    corruptSegment(dir, rootGz);

    const report = bus.verifyAllDurableLogSegmentChain();
    assert.equal(report.ok, false);
    assert.equal(report.root.ok, false);
    assert.equal(report.root.issues.length, 1);
    assert.equal(report.root.issues[0].kind, 'hash');
    assert.equal(report.root.issues[0].path, rootGz);
    assert.equal(report.root.issues[0].topic, 't');
    assert.deepEqual(report.namespaces, [
      { namespace: 'team', ok: true, segments: 1, issues: [] },
    ]);
    bus.close();
  });

  it('issues from different logs stay on their own rows, unmerged', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    const team = bus.createNamespace('team');
    await archiveRootSegments(bus, dir, 1);
    await archiveChildSegments(team, dir, 'team', 1);
    const [rootGz] = segmentGzFiles(dir, 't');
    corruptSegment(dir, rootGz);
    // A segment file landed in the child log outside the chained path.
    writeFileSync(
      join(childDir(dir, 'team'), 'team%2Forders.seg-100-104.jsonl.gz'),
      gzipSync('rogue'),
    );

    const report = bus.verifyAllDurableLogSegmentChain();
    assert.equal(report.ok, false);
    assert.deepEqual(report.root.issues.map((i) => i.kind), ['hash']);
    assert.equal(report.namespaces.length, 1);
    assert.deepEqual(report.namespaces[0].issues.map((i) => i.kind), ['rogue']);
    assert.equal(report.namespaces[0].issues[0].topic, 'team/orders');
    bus.close();
  });

  it('a namespace registered before the durable log was enabled is skipped, covered by the root row', async () => {
    const dir = freshDir();
    const bus = new EventBus({});
    const early = bus.createNamespace('early');
    bus.setDurableLog(dir);
    bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 }, 'ops');
    const late = bus.createNamespace('late');
    // `early` has no child log: its topics fell back to the root log.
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
    assert.deepEqual(bus.verifyAllDurableLogSegmentChain(), {
      ok: true,
      segments: 3,
      root: { ok: true, segments: 2, issues: [] },
      namespaces: [{ namespace: 'late', ok: true, segments: 1, issues: [] }],
    });
    bus.close();
  });

  it('a bus without a durable log reports an empty chain and no namespace rows', () => {
    const bus = new EventBus({});
    bus.createNamespace('t1');
    assert.deepEqual(bus.verifyAllDurableLogSegmentChain(), {
      ok: true,
      segments: 0,
      root: { ok: true, segments: 0, issues: [] },
      namespaces: [],
    });
    bus.close();
  });

  it('segments is the exact sum over root and every namespace row', async () => {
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

    const report = bus.verifyAllDurableLogSegmentChain();
    assert.equal(report.ok, true);
    assert.equal(report.segments, 6);
    assert.equal(
      report.segments,
      report.root.segments +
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

  it('rows agree with the root and single-namespace verifies, and verifying writes no audit', async () => {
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
    const report = bus.verifyAllDurableLogSegmentChain();
    // Read-only: a second call reports the same damage, unaudited.
    assert.deepEqual(bus.verifyAllDurableLogSegmentChain(), report);
    assert.equal(bus.getSubscriptionAudit().length, auditBefore);

    assert.deepEqual(report.root, bus.verifyDurableLogSegmentChain());
    for (const row of report.namespaces) {
      const { namespace, ...single } = row;
      assert.deepEqual(single, bus.verifyNamespaceDurableLogSegmentChain(namespace));
    }
    assert.equal(report.ok, false);
    bus.close();
  });
});
