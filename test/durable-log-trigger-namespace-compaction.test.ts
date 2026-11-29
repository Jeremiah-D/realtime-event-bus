/**
 * Manual durable-log compaction trigger for namespace child logs (EB-577),
 * the namespace twin of `triggerDurableLogCompaction` (EB-573).
 *
 * `triggerNamespaceDurableLogCompaction(namespace, topic?, actor?)`
 * rewrites the live file of one topic — or of every topic with live
 * records in that namespace when no topic is given — at once, so an
 * operator can reclaim dead weight (expired records, superseded keys)
 * inside a maintenance window instead of waiting for the next append
 * to cross twice the bound. It runs the child log's compaction
 * directly: the same key-TTL / age-retention / byte-bound /
 * keyed-compaction pipeline reclaims the space synchronously, and only
 * the live file is rewritten — archived segments are untouched, and
 * seq-0 delayed-delivery schedule records never age out. This closes
 * the third step of the rotate → archive → compact chain inside the
 * namespace. Only that namespace's child log compacts — the root log
 * and every other namespace's child log keep their live files. The
 * trigger is audited as `durable_log_namespace_compaction_triggered`
 * (`{ namespace, topics }` — only the namespace and the compacted
 * topics, never record counts or byte totals). A topic already inside
 * every bound is silently skipped (not listed, not rewritten), as are
 * an empty or unknown topic, and a second trigger right after the
 * first reports an empty list. A bus with no durable log, an unknown
 * namespace, or a namespace registered before the durable log was
 * enabled (it has no child log) refuses fail-closed.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-ns-compaction-trigger-'));

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

/** The live-file lines for one topic of one namespace's child log. */
const linesOf = (dir: string, namespace: string, topic: string) =>
  readFileSync(join(childDir(dir, namespace), `${encodeURIComponent(topic)}.log`), 'utf8')
    .split('\n')
    .filter((l) => l.length > 0);

/** The live-file bytes for one topic of one namespace's child log. */
const bytesOf = (dir: string, namespace: string, topic: string) =>
  readFileSync(join(childDir(dir, namespace), `${encodeURIComponent(topic)}.log`), 'utf8')
    .length;

/** The live-file lines for one topic of the root log. */
const rootLinesOf = (dir: string, topic: string) =>
  readFileSync(join(dir, `${encodeURIComponent(topic)}.log`), 'utf8')
    .split('\n')
    .filter((l) => l.length > 0);

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_namespace_compaction_triggered' });

/** The child log object of one namespace. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

/** The bus's root durable log (private field, reached the way the other durable-log revision tests reach it). */
const logOf = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog;

test('tightening the bound then triggering reclaims at once: the file shrinks and readSince keeps exactly the newest records', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const ns = bus.createNamespace('t1');
  for (let i = 0; i < 10; i++) ns.publish('orders', i);
  assert.equal(linesOf(dir, 't1', 't1/orders').length, 10);
  const beforeBytes = bytesOf(dir, 't1', 't1/orders');
  // Tightening alone compacts nothing (EB-322): the file and the read
  // view are untouched until the trigger runs.
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.equal(linesOf(dir, 't1', 't1/orders').length, 10);
  assert.equal(bytesOf(dir, 't1', 't1/orders'), beforeBytes);
  assert.deepEqual(
    childLog(bus, 't1')
      .readSince('t1/orders', 0)
      .map((r) => r.seq),
    [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
  );
  assert.deepEqual(bus.triggerNamespaceDurableLogCompaction('t1', 't1/orders'), {
    compacted: ['t1/orders'],
  });
  assert.ok(bytesOf(dir, 't1', 't1/orders') < beforeBytes);
  assert.equal(linesOf(dir, 't1', 't1/orders').length, 4);
  assert.deepEqual(
    childLog(bus, 't1')
      .readSince('t1/orders', 0)
      .map((r) => [r.seq, r.payload]),
    [
      [7, 6],
      [8, 7],
      [9, 8],
      [10, 9],
    ],
  );
});

test('a trigger with no topic compacts every over-bounds topic in that namespace and skips the in-bounds one', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const ns = bus.createNamespace('t1');
  for (let i = 0; i < 10; i++) ns.publish('a', i);
  for (let i = 0; i < 10; i++) ns.publish('b', i);
  ns.publish('c', 0);
  ns.publish('c', 1);
  bus.setDurableLogMaxEntriesPerTopic(4);
  const cBytes = bytesOf(dir, 't1', 't1/c');
  const result = bus.triggerNamespaceDurableLogCompaction('t1');
  assert.deepEqual([...result.compacted].sort(), ['t1/a', 't1/b']);
  assert.equal(linesOf(dir, 't1', 't1/a').length, 4);
  assert.equal(linesOf(dir, 't1', 't1/b').length, 4);
  // The in-bounds topic was not listed and its file was not rewritten.
  assert.equal(bytesOf(dir, 't1', 't1/c'), cBytes);
  assert.equal(linesOf(dir, 't1', 't1/c').length, 2);
});

test('an empty or non-string topic refuses; a bad actor refuses; no audit', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const ns = bus.createNamespace('t1');
  ns.publish('orders', 0);
  assert.throws(
    () => bus.triggerNamespaceDurableLogCompaction('t1', '', 'ops'),
    /non-empty string/,
  );
  assert.throws(
    () => bus.triggerNamespaceDurableLogCompaction('t1', 42 as never),
    /non-empty string/,
  );
  assert.throws(
    () => bus.triggerNamespaceDurableLogCompaction('t1', 't1/orders', ''),
    RangeError,
  );
  assert.equal(audit(bus).length, 0);
});

test('an unknown topic is skipped silently and a relative name is an unknown topic too', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const ns = bus.createNamespace('t1');
  for (let i = 0; i < 10; i++) ns.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  const beforeBytes = bytesOf(dir, 't1', 't1/orders');
  assert.deepEqual(bus.triggerNamespaceDurableLogCompaction('t1', 'nope'), {
    compacted: [],
  });
  // A relative name is an unknown topic to the child log, which keys
  // topics as `<namespace>/<topic>` — it skips silently too.
  assert.deepEqual(bus.triggerNamespaceDurableLogCompaction('t1', 'orders'), {
    compacted: [],
  });
  assert.equal(bytesOf(dir, 't1', 't1/orders'), beforeBytes);
  // The skips were harmless: the real topic still compacts afterwards.
  assert.deepEqual(bus.triggerNamespaceDurableLogCompaction('t1', 't1/orders'), {
    compacted: ['t1/orders'],
  });
  assert.equal(linesOf(dir, 't1', 't1/orders').length, 4);
});

test('the root log and other namespace child logs are untouched', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const ns1 = bus.createNamespace('t1');
  const ns2 = bus.createNamespace('t2');
  for (let i = 0; i < 10; i++) bus.publish('root', i);
  for (let i = 0; i < 10; i++) ns1.publish('orders', i);
  for (let i = 0; i < 10; i++) ns2.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.deepEqual(bus.triggerNamespaceDurableLogCompaction('t1', 't1/orders'), {
    compacted: ['t1/orders'],
  });
  // Only t1's live file was rewritten: the root topic and the other
  // namespace's topic still hold all ten live records.
  assert.equal(rootLinesOf(dir, 'root').length, 10);
  assert.equal(linesOf(dir, 't2', 't2/orders').length, 10);
  assert.deepEqual(
    logOf(bus)
      .readSince('root', 0)
      .map((r) => r.payload),
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
  );
  assert.deepEqual(
    childLog(bus, 't2')
      .readSince('t2/orders', 0)
      .map((r) => r.payload),
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
  );
  // And t2's own trigger still finds its dead weight afterwards.
  assert.deepEqual(bus.triggerNamespaceDurableLogCompaction('t2', 't2/orders'), {
    compacted: ['t2/orders'],
  });
  assert.equal(linesOf(dir, 't2', 't2/orders').length, 4);
});

test('an invalid or unknown namespace refuses; an empty namespace refuses; no audit', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  bus.createNamespace('t1');
  assert.throws(
    () => bus.triggerNamespaceDurableLogCompaction('', 't1/orders'),
    /non-empty string/,
  );
  assert.throws(
    () => bus.triggerNamespaceDurableLogCompaction('t1/x', 't1/orders'),
    /must not contain "\/"/,
  );
  assert.throws(
    () => bus.triggerNamespaceDurableLogCompaction('nope', 'nope/orders'),
    /unknown namespace/,
  );
  assert.equal(audit(bus).length, 0);
});

test('a namespace registered before the durable log was enabled has no child log and refuses, while its topics still compact via the root trigger', () => {
  const dir = freshDir();
  const bus = new EventBus({});
  const ns = bus.createNamespace('t1');
  bus.setDurableLog(dir);
  for (let i = 0; i < 10; i++) ns.publish('orders', i);
  assert.throws(
    () => bus.triggerNamespaceDurableLogCompaction('t1', 't1/orders'),
    /has no child log/,
  );
  assert.equal(audit(bus).length, 0);
  // The namespace's topics fell back to the root log, which the root
  // trigger already covers — compact them there instead.
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.deepEqual(bus.triggerDurableLogCompaction('t1/orders'), {
    compacted: ['t1/orders'],
  });
  assert.deepEqual(
    logOf(bus)
      .readSince('t1/orders', 0)
      .map((r) => r.seq),
    [7, 8, 9, 10],
  );
});

test('bus without a durable log refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerNamespaceDurableLogCompaction('t1'),
    /requires EventBusOptions.durableLogDir/,
  );
  assert.throws(
    () => bus.triggerNamespaceDurableLogCompaction('t1', 't1/orders', 'ops'),
    /requires EventBusOptions.durableLogDir/,
  );
  assert.equal(audit(bus).length, 0);
});

test('the trigger is audited exactly: actor, namespace and compacted topics, never record counts or byte totals', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const ns = bus.createNamespace('t1');
  for (let i = 0; i < 10; i++) ns.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.deepEqual(
    bus.triggerNamespaceDurableLogCompaction('t1', 't1/orders', 'ops-oncall'),
    { compacted: ['t1/orders'] },
  );
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, { namespace: 't1', topics: ['t1/orders'] });
  // A record count or a byte total must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes('bytes'), false);
  // A second trigger right after the first is audited with an empty list.
  assert.deepEqual(
    bus.triggerNamespaceDurableLogCompaction('t1', 't1/orders', 'ops-oncall'),
    { compacted: [] },
  );
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, { namespace: 't1', topics: [] });
});
