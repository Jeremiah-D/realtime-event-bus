/**
 * Bus-level durable-log segment-chain live verification for one topic
 * (EB-626), the topic twin of `verifyDurableLogSegmentChain` (EB-569)
 * and `verifyNamespaceDurableLogSegmentChain` (EB-578).
 *
 * `EventBus.verifyTopicDurableLogSegmentChain(topic)` checks one topic's
 * chain from the in-memory chain view of the log that owns the topic —
 * no stop, no manifest re-read, no race with the archive pass — scoped
 * to that topic alone: entries, tail, and the rogue scan only look at
 * the named topic, and `segments` counts only its sealed segments, so
 * sibling damage never mixes into the report. Routing follows
 * `durableLogForTopic` (EB-623): a namespaced topic verifies against
 * its namespace's child log, or the root log when the namespace was
 * registered before the durable log was enabled.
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

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-durable-verify-topic-chain-'));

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

const chainLines = (dir: string): string[] => {
  try {
    return readFileSync(join(dir, '__segment_chain.jsonl'), 'utf8')
      .split('\n')
      .filter((l) => l.length > 0);
  } catch {
    return [];
  }
};

/**
 * Archives `segments` 5-record segments on one root topic through the
 * bus, waiting until the log dir holds `chainTotal` chain lines in all
 * (siblings on the same log share the manifest).
 */
async function archiveRootSegments(
  bus: EventBus,
  dir: string,
  topic: string,
  segments: number,
  chainTotal: number,
): Promise<void> {
  for (let i = 0; i < segments * 5; i++) {
    bus.publish(topic, i + 1);
  }
  await waitFor(
    () =>
      segmentTmpFiles(dir, topic).length === 0 &&
      segmentGzFiles(dir, topic).length === segments,
  );
  await waitFor(() => chainLines(dir).length === chainTotal);
}

/** Archives `segments` 5-record segments on one namespace's 'orders' topic. */
async function archiveChildSegments(
  ns: NamespaceHandle,
  dir: string,
  namespace: string,
  segments: number,
): Promise<void> {
  for (let i = 0; i < segments * 5; i++) {
    ns.publish('orders', i + 1);
  }
  const cdir = childDir(dir, namespace);
  const topic = `${namespace}/orders`;
  await waitFor(
    () =>
      segmentTmpFiles(cdir, topic).length === 0 &&
      segmentGzFiles(cdir, topic).length === segments,
  );
  await waitFor(() => chainLines(cdir).length === segments);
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
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 }, 'ops');
  return bus;
}

describe('durable log segment chain live verification for one topic (EB-626)', () => {
  it('clean topic chain verifies ok and counts only that topic sealed segments, unaudited', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    await archiveRootSegments(bus, dir, 'orders', 2, 2);
    await archiveRootSegments(bus, dir, 'payments', 1, 3);

    const auditBefore = bus.getSubscriptionAudit().length;
    const report = bus.verifyTopicDurableLogSegmentChain('orders');
    assert.equal(report.ok, true);
    assert.equal(report.segments, 2);
    assert.deepEqual(report.issues, []);
    // The sibling's segment is not in this report, and the whole-log
    // report still counts all three.
    assert.equal(bus.verifyTopicDurableLogSegmentChain('payments').segments, 1);
    assert.equal(bus.verifyDurableLogSegmentChain().segments, 3);
    // Read-only: verification writes no audit entry.
    assert.equal(bus.getSubscriptionAudit().length, auditBefore);
    bus.close();
  });

  it('a rewritten segment of the topic is a live hash issue, sibling stays clean', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    await archiveRootSegments(bus, dir, 'orders', 1, 1);
    await archiveRootSegments(bus, dir, 'payments', 1, 2);
    const [gzName] = segmentGzFiles(dir, 'orders');
    corruptSegment(dir, gzName);

    // Same bus instance, no restart: the in-memory chain still names the
    // original digest, so the tamper surfaces immediately.
    const report = bus.verifyTopicDurableLogSegmentChain('orders');
    assert.equal(report.ok, false);
    assert.equal(report.segments, 1);
    assert.equal(report.issues.length, 1);
    const issue = report.issues[0];
    assert.equal(issue.kind, 'hash');
    assert.equal(issue.path, gzName);
    assert.equal(issue.topic, 'orders');
    assert.equal(issue.segmentId, '1-5');
    assert.deepEqual(bus.verifyTopicDurableLogSegmentChain('payments'), {
      ok: true,
      segments: 1,
      issues: [],
    });
    bus.close();
  });

  it('tampering a sibling topic leaves this topic report clean', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    await archiveRootSegments(bus, dir, 'orders', 1, 1);
    await archiveRootSegments(bus, dir, 'payments', 1, 2);
    const [gzName] = segmentGzFiles(dir, 'payments');
    corruptSegment(dir, gzName);

    // The tampering is real: the whole-log report and the sibling's
    // report both break — but this topic's report stays clean.
    assert.equal(bus.verifyDurableLogSegmentChain().ok, false);
    assert.equal(bus.verifyTopicDurableLogSegmentChain('payments').ok, false);
    const report = bus.verifyTopicDurableLogSegmentChain('orders');
    assert.equal(report.ok, true);
    assert.equal(report.segments, 1);
    assert.deepEqual(report.issues, []);
    bus.close();
  });

  it('a segment file of the topic gone from disk is a live missing issue', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    await archiveRootSegments(bus, dir, 'orders', 1, 1);
    await archiveRootSegments(bus, dir, 'payments', 1, 2);
    const [gzName] = segmentGzFiles(dir, 'orders');
    unlinkSync(join(dir, gzName));

    const report = bus.verifyTopicDurableLogSegmentChain('orders');
    assert.equal(report.ok, false);
    assert.equal(report.issues.length, 1);
    const issue = report.issues[0];
    assert.equal(issue.kind, 'missing');
    assert.equal(issue.path, gzName);
    assert.equal(issue.topic, 'orders');
    assert.equal(issue.segmentId, '1-5');
    assert.equal(bus.verifyTopicDurableLogSegmentChain('payments').ok, true);
    bus.close();
  });

  it('an unchained segment file is a rogue issue only in its own topic report', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    await archiveRootSegments(bus, dir, 'orders', 1, 1);
    await archiveRootSegments(bus, dir, 'payments', 1, 2);
    // Segment files that landed outside the chained archive path, one
    // per topic.
    writeFileSync(join(dir, 'orders.seg-100-104.jsonl.gz'), gzipSync('rogue'));
    writeFileSync(join(dir, 'payments.seg-100-104.jsonl.gz'), gzipSync('rogue'));

    const report = bus.verifyTopicDurableLogSegmentChain('orders');
    assert.equal(report.ok, false);
    assert.equal(report.segments, 1);
    assert.equal(report.issues.length, 1);
    const issue = report.issues[0];
    assert.equal(issue.kind, 'rogue');
    assert.equal(issue.path, 'orders.seg-100-104.jsonl.gz');
    assert.equal(issue.topic, 'orders');
    assert.equal(issue.segmentId, '100-104');
    // The sibling's rogue belongs to the sibling's report, not this one.
    const sibling = bus.verifyTopicDurableLogSegmentChain('payments');
    assert.equal(sibling.issues.length, 1);
    assert.equal(sibling.issues[0].path, 'payments.seg-100-104.jsonl.gz');
    bus.close();
  });

  it('a namespaced topic verifies against its namespace child log', async () => {
    const dir = freshDir();
    const bus = new EventBus({ durableLogDir: dir });
    const ns = bus.createNamespace('team');
    // Rotation fans out to the child log (EB-566).
    bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 }, 'ops');
    await archiveRootSegments(bus, dir, 't', 1, 1);
    await archiveChildSegments(ns, dir, 'team', 1);
    const [gzName] = segmentGzFiles(childDir(dir, 'team'), 'team/orders');
    corruptSegment(childDir(dir, 'team'), gzName);

    const report = bus.verifyTopicDurableLogSegmentChain('team/orders');
    assert.equal(report.ok, false);
    assert.equal(report.segments, 1);
    assert.equal(report.issues.length, 1);
    assert.equal(report.issues[0].kind, 'hash');
    assert.equal(report.issues[0].topic, 'team/orders');
    assert.equal(report.issues[0].path, gzName);
    // The root log is untouched: its report and its topic stay clean.
    assert.deepEqual(bus.verifyDurableLogSegmentChain(), {
      ok: true,
      segments: 1,
      issues: [],
    });
    assert.equal(bus.verifyTopicDurableLogSegmentChain('t').ok, true);
    bus.close();
  });

  it('a namespace registered before the durable log was enabled verifies via the root fallback', async () => {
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
    await waitFor(() => chainLines(dir).length === 2);

    // No child log exists; the topic fell back to the root log
    // (`durableLogForTopic` `?? root`), and the topic verify follows it
    // there instead of refusing.
    const report = bus.verifyTopicDurableLogSegmentChain('t1/orders');
    assert.equal(report.ok, true);
    assert.equal(report.segments, 2);
    assert.deepEqual(report.issues, []);
    bus.close();
  });

  it('a bus without a durable log reports an empty chain, and an empty topic throws RangeError', () => {
    const bus = new EventBus({});
    assert.deepEqual(bus.verifyTopicDurableLogSegmentChain('orders'), {
      ok: true,
      segments: 0,
      issues: [],
    });
    assert.throws(() => bus.verifyTopicDurableLogSegmentChain(''), /non-empty string/);
    bus.close();

    const dir = freshDir();
    const withLog = busWithLog(dir);
    assert.throws(() => withLog.verifyTopicDurableLogSegmentChain(''), /non-empty string/);
    withLog.close();
  });

  it('a topic with no sealed segments reports an empty chain and the live segment is never counted', async () => {
    const dir = freshDir();
    const bus = busWithLog(dir);
    await archiveRootSegments(bus, dir, 'payments', 1, 1);
    for (let i = 1; i <= 3; i++) bus.publish('orders', i);
    // Below the rotation budget: nothing sealed, nothing chained — even
    // though a sibling on the same log has a sealed segment.
    assert.equal(segmentGzFiles(dir, 'orders').length, 0);
    assert.deepEqual(bus.verifyTopicDurableLogSegmentChain('orders'), {
      ok: true,
      segments: 0,
      issues: [],
    });
    // A topic the log has never seen is likewise an empty chain.
    assert.deepEqual(bus.verifyTopicDurableLogSegmentChain('nope'), {
      ok: true,
      segments: 0,
      issues: [],
    });
    bus.close();
  });
});
