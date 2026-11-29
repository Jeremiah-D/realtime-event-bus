/**
 * Bus-level durable-log segment-chain live verification for namespace
 * child logs (EB-578), the namespace twin of
 * `verifyDurableLogSegmentChain` (EB-569).
 *
 * `EventBus.verifyNamespaceDurableLogSegmentChain(namespace)` checks one
 * namespace's child log from the child log's own in-memory chain view —
 * no stop, no manifest re-read, no race with the archive pass — so the
 * same five issue kinds as the offline `verifySegmentChain` are
 * observable while the bus keeps publishing. Only the named namespace's
 * child log is verified: the root log and every other namespace's child
 * log are not in the report, and a namespace registered before the
 * durable log was enabled has no child log at all — its topics fell back
 * to the root log, which the root verify already covers.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { gzipSync } from 'node:zlib';
import {
  mkdtempSync,
  readdirSync,
  readFileSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import type { NamespaceHandle } from '../src/namespace.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-durable-verify-ns-chain-'));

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

const chainManifestPath = (dir: string): string => join(dir, '__segment_chain.jsonl');

const chainLines = (dir: string): string[] =>
  readFileSync(chainManifestPath(dir), 'utf8')
    .split('\n')
    .filter((l) => l.length > 0);

/** Archives `segments` 5-record segments on root topic 't' through the bus. */
async function archiveRootSegments(bus: EventBus, dir: string, segments: number): Promise<void> {
  let seq = 0;
  for (let s = 0; s < segments; s++) {
    for (let i = 0; i < 5; i++) {
      seq += 1;
      bus.publish('t', seq);
    }
  }
  await waitFor(
    () => segmentTmpFiles(dir, 't').length === 0 && segmentGzFiles(dir, 't').length === segments,
  );
  await waitFor(() => {
    try {
      return chainLines(dir).length === segments;
    } catch {
      return false;
    }
  });
}

/** Archives `segments` 5-record segments on one namespace's 'orders' topic. */
async function archiveChildSegments(
  ns: NamespaceHandle,
  dir: string,
  namespace: string,
  segments: number,
): Promise<void> {
  let seq = 0;
  for (let s = 0; s < segments; s++) {
    for (let i = 0; i < 5; i++) {
      seq += 1;
      ns.publish('orders', seq);
    }
  }
  const cdir = childDir(dir, namespace);
  const topic = `${namespace}/orders`;
  await waitFor(
    () =>
      segmentTmpFiles(cdir, topic).length === 0 &&
      segmentGzFiles(cdir, topic).length === segments,
  );
  await waitFor(() => {
    try {
      return chainLines(cdir).length === segments;
    } catch {
      return false;
    }
  });
}

/** Flips one byte of the archived segment so its bytes no longer match the chain digest. */
function corruptSegment(dir: string, gzName: string): void {
  const p = join(dir, gzName);
  const bytes = readFileSync(p);
  assert.ok(bytes.length > 10, 'segment must have content to corrupt');
  bytes[10] = bytes[10] ^ 0xff;
  writeFileSync(p, bytes);
}

/** A bus with a durable log, rotation at 5 records per segment, and one namespace. */
function busWithNamespace(dir: string, namespace: string): { bus: EventBus; ns: NamespaceHandle } {
  const bus = new EventBus({ durableLogDir: dir });
  const ns = bus.createNamespace(namespace);
  // Rotation fans out to the child log (EB-566).
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 }, 'ops');
  return { bus, ns };
}

describe('durable log segment chain live verification for a namespace (EB-578)', () => {
  it('clean namespace chain verifies ok and counts only that namespace sealed segments', async () => {
    const dir = freshDir();
    const { bus, ns } = busWithNamespace(dir, 'team');
    await archiveRootSegments(bus, dir, 2);
    await archiveChildSegments(ns, dir, 'team', 2);

    const report = bus.verifyNamespaceDurableLogSegmentChain('team');
    assert.equal(report.ok, true);
    assert.equal(report.segments, 2);
    assert.deepEqual(report.issues, []);
    // The root log's two segments are not in the namespace report, and
    // the namespace's two are not in the root report.
    assert.equal(bus.verifyDurableLogSegmentChain().segments, 2);
    bus.close();
  });

  it('a rewritten namespace segment is a live hash issue without restarting', async () => {
    const dir = freshDir();
    const { bus, ns } = busWithNamespace(dir, 'team');
    await archiveChildSegments(ns, dir, 'team', 1);
    const [gzName] = segmentGzFiles(childDir(dir, 'team'), 'team/orders');
    corruptSegment(childDir(dir, 'team'), gzName);

    // Same bus instance, no restart: the in-memory chain still names the
    // original digest, so the tamper surfaces immediately.
    const report = bus.verifyNamespaceDurableLogSegmentChain('team');
    assert.equal(report.ok, false);
    assert.equal(report.segments, 1);
    assert.equal(report.issues.length, 1);
    const issue = report.issues[0];
    assert.equal(issue.kind, 'hash');
    assert.equal(issue.path, gzName);
    assert.equal(issue.topic, 'team/orders');
    assert.equal(issue.segmentId, '1-5');
    bus.close();
  });

  it('a namespace segment file gone from disk is a live missing issue', async () => {
    const dir = freshDir();
    const { bus, ns } = busWithNamespace(dir, 'team');
    await archiveChildSegments(ns, dir, 'team', 1);
    const [gzName] = segmentGzFiles(childDir(dir, 'team'), 'team/orders');
    unlinkSync(join(childDir(dir, 'team'), gzName));

    const report = bus.verifyNamespaceDurableLogSegmentChain('team');
    assert.equal(report.ok, false);
    assert.equal(report.issues.length, 1);
    const issue = report.issues[0];
    assert.equal(issue.kind, 'missing');
    assert.equal(issue.path, gzName);
    assert.equal(issue.topic, 'team/orders');
    assert.equal(issue.segmentId, '1-5');
    bus.close();
  });

  it('an unchained segment file in the child log dir is a live rogue issue', async () => {
    const dir = freshDir();
    const { bus, ns } = busWithNamespace(dir, 'team');
    await archiveChildSegments(ns, dir, 'team', 1);
    // A segment file landed outside the chained archive path.
    writeFileSync(
      join(childDir(dir, 'team'), 'team%2Forders.seg-100-104.jsonl.gz'),
      gzipSync('rogue'),
    );

    const report = bus.verifyNamespaceDurableLogSegmentChain('team');
    assert.equal(report.ok, false);
    const rogue = report.issues.filter((i) => i.kind === 'rogue');
    assert.equal(rogue.length, 1);
    assert.equal(rogue[0].path, 'team%2Forders.seg-100-104.jsonl.gz');
    assert.equal(rogue[0].topic, 'team/orders');
    assert.equal(rogue[0].segmentId, '100-104');
    bus.close();
  });

  it('tampering the root log and another namespace leaves this namespace report clean', async () => {
    const dir = freshDir();
    const bus = new EventBus({ durableLogDir: dir });
    const team = bus.createNamespace('team');
    const other = bus.createNamespace('other');
    bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 }, 'ops');
    await archiveRootSegments(bus, dir, 1);
    await archiveChildSegments(team, dir, 'team', 1);
    await archiveChildSegments(other, dir, 'other', 1);
    const [rootGz] = segmentGzFiles(dir, 't');
    corruptSegment(dir, rootGz);
    const [otherGz] = segmentGzFiles(childDir(dir, 'other'), 'other/orders');
    corruptSegment(childDir(dir, 'other'), otherGz);

    // The tampering is real: the root report and the other namespace's
    // report both break — but this namespace's report stays clean.
    assert.equal(bus.verifyDurableLogSegmentChain().ok, false);
    assert.equal(bus.verifyNamespaceDurableLogSegmentChain('other').ok, false);
    const report = bus.verifyNamespaceDurableLogSegmentChain('team');
    assert.equal(report.ok, true);
    assert.equal(report.segments, 1);
    assert.deepEqual(report.issues, []);
    bus.close();
  });

  it('a bus without a durable log reports an empty chain', () => {
    const bus = new EventBus({});
    const report = bus.verifyNamespaceDurableLogSegmentChain('t1');
    assert.deepEqual(report, { ok: true, segments: 0, issues: [] });
    bus.close();
  });

  it('an unknown namespace throws RangeError', () => {
    const dir = freshDir();
    const { bus } = busWithNamespace(dir, 'team');
    assert.throws(
      () => bus.verifyNamespaceDurableLogSegmentChain('nope'),
      /unknown namespace/,
    );
    bus.close();
  });

  it('a namespace registered before the durable log was enabled has no child log and refuses, while its topics still verify via the root report', async () => {
    const dir = freshDir();
    const bus = new EventBus({});
    const ns = bus.createNamespace('t1');
    bus.setDurableLog(dir);
    bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 }, 'ops');
    for (let i = 1; i <= 10; i++) ns.publish('orders', i);
    await waitFor(
      () =>
        segmentTmpFiles(dir, 't1/orders').length === 0 &&
        segmentGzFiles(dir, 't1/orders').length === 2,
    );
    await waitFor(() => {
      try {
        return chainLines(dir).length === 2;
      } catch {
        return false;
      }
    });

    assert.throws(
      () => bus.verifyNamespaceDurableLogSegmentChain('t1'),
      /has no child log/,
    );
    // The namespace's topics fell back to the root log, which the root
    // verify already covers — verify them there instead.
    const root = bus.verifyDurableLogSegmentChain();
    assert.equal(root.ok, true);
    assert.equal(root.segments, 2);
    assert.deepEqual(root.issues, []);
    bus.close();
  });

  it('an invalid namespace prefix throws RangeError', () => {
    const dir = freshDir();
    const { bus } = busWithNamespace(dir, 'team');
    assert.throws(
      () => bus.verifyNamespaceDurableLogSegmentChain(''),
      /non-empty string/,
    );
    assert.throws(
      () => bus.verifyNamespaceDurableLogSegmentChain('team/x'),
      /must not contain "\/"/,
    );
    bus.close();
  });

  it('a child log with no sealed segments reports an empty chain and the live segment is never counted', () => {
    const dir = freshDir();
    const { bus, ns } = busWithNamespace(dir, 'team');
    for (let i = 1; i <= 3; i++) ns.publish('orders', i);
    // Below the rotation budget: nothing sealed, nothing chained.
    assert.equal(segmentGzFiles(childDir(dir, 'team'), 'team/orders').length, 0);

    const report = bus.verifyNamespaceDurableLogSegmentChain('team');
    assert.deepEqual(report, { ok: true, segments: 0, issues: [] });
    bus.close();
  });
});
