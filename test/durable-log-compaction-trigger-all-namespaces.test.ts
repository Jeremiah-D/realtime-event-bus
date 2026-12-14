/**
 * Manual durable-log compaction trigger for every namespace's child
 * log at once (EB-631): `triggerAllNamespacesDurableLogCompaction(topic?, actor?)`
 * rewrites the live file of one topic — or of every topic with live
 * records when no topic is given — on each namespace child log in
 * registration order, the all-namespaces fan-out of the namespace
 * trigger (EB-577), audited once as
 * `durable_log_all_namespaces_compaction_triggered` with the compacted
 * topics overall and per namespace, never record counts or byte
 * totals. The root log is untouched. A namespace registered before
 * the durable log was enabled has no child log and is skipped, not
 * refused (unlike EB-577), its topics having fallen back to the root
 * log, which the root trigger (EB-573) covers. A bus with no durable
 * log refuses fail-closed.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () =>
  mkdtempSync(join(tmpdir(), 'eb-all-namespaces-compaction-trigger-'));

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

/** The live-file lines for one topic in one log directory. */
const linesIn = (dir: string, topic: string) =>
  readFileSync(join(dir, `${encodeURIComponent(topic)}.log`), 'utf8')
    .split('\n')
    .filter((l) => l.length > 0);

/** The live-file bytes for one topic in one log directory. */
const bytesIn = (dir: string, topic: string) =>
  readFileSync(join(dir, `${encodeURIComponent(topic)}.log`), 'utf8').length;

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({
    action: 'durable_log_all_namespaces_compaction_triggered',
  });

/** One namespace's child log object. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

/** Publishes ten records to the root topic. */
function seedRootOverBounds(bus: EventBus): void {
  for (let i = 0; i < 10; i++) bus.publish('root', i);
}

test('one trigger compacts every namespace child log and leaves the root log untouched', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedRootOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  for (let i = 0; i < 10; i++) t2.publish('orders', i);
  // Tightening alone compacts nothing (EB-322) on any log.
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/orders').length, 10);
  assert.equal(linesIn(childDir(dir, 't2'), 't2/orders').length, 10);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogCompaction(), {
    compacted: ['t1/orders', 't2/orders'],
    namespaces: [
      { namespace: 't1', compacted: ['t1/orders'] },
      { namespace: 't2', compacted: ['t2/orders'] },
    ],
  });
  // The root log keeps every record; only the child logs compacted.
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/orders').length, 4);
  assert.equal(linesIn(childDir(dir, 't2'), 't2/orders').length, 4);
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
  assert.deepEqual(
    childLog(bus, 't2')
      .readSince('t2/orders', 0)
      .map((r) => r.seq),
    [7, 8, 9, 10],
  );
});

test('a topic filter compacts only that topic, on whichever child log holds it', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedRootOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  for (let i = 0; i < 10; i++) t2.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  // A namespaced topic matches only its own child log; the sibling
  // namespace and the root log compact nothing for it.
  assert.deepEqual(bus.triggerAllNamespacesDurableLogCompaction('t1/orders'), {
    compacted: ['t1/orders'],
    namespaces: [
      { namespace: 't1', compacted: ['t1/orders'] },
      { namespace: 't2', compacted: [] },
    ],
  });
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/orders').length, 4);
  assert.equal(linesIn(childDir(dir, 't2'), 't2/orders').length, 10);
  // A root topic matches no child log and never compacts the root.
  assert.deepEqual(bus.triggerAllNamespacesDurableLogCompaction('root'), {
    compacted: [],
    namespaces: [
      { namespace: 't1', compacted: [] },
      { namespace: 't2', compacted: [] },
    ],
  });
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(linesIn(childDir(dir, 't2'), 't2/orders').length, 10);
});

test('a namespace registered before the durable log was enabled is skipped, not refused', () => {
  const dir = freshDir();
  const bus = new EventBus({});
  const early = bus.createNamespace('early');
  bus.setDurableLog(dir);
  const late = bus.createNamespace('late');
  seedRootOverBounds(bus);
  for (let i = 0; i < 10; i++) early.publish('orders', i);
  for (let i = 0; i < 10; i++) late.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  // The single-namespace trigger refuses the childless namespace
  // (EB-577); the fan-out skips it and still compacts the rest.
  assert.throws(
    () => bus.triggerNamespaceDurableLogCompaction('early'),
    /has no child log/,
  );
  assert.deepEqual(bus.triggerAllNamespacesDurableLogCompaction(), {
    compacted: ['late/orders'],
    namespaces: [{ namespace: 'late', compacted: ['late/orders'] }],
  });
  // `early`'s topic fell back to the root log, which this trigger
  // leaves alone — the root trigger (EB-573) is what covers it.
  assert.equal(linesIn(dir, 'early/orders').length, 10);
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(linesIn(childDir(dir, 'late'), 'late/orders').length, 4);
});

test('in-bounds topics are skipped unrewritten on every child log while over-bounds topics compact', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  seedRootOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  t1.publish('small', 0);
  t1.publish('small', 1);
  bus.setDurableLogMaxEntriesPerTopic(4);
  const childSmallBytes = bytesIn(childDir(dir, 't1'), 't1/small');
  assert.deepEqual(bus.triggerAllNamespacesDurableLogCompaction(), {
    compacted: ['t1/orders'],
    namespaces: [{ namespace: 't1', compacted: ['t1/orders'] }],
  });
  assert.equal(bytesIn(childDir(dir, 't1'), 't1/small'), childSmallBytes);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/small').length, 2);
  assert.equal(linesIn(dir, 'root').length, 10);
});

test('a bus with no namespaces records an empty result and still audits', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  seedRootOverBounds(bus);
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogCompaction(), {
    compacted: [],
    namespaces: [],
  });
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { topics: [], namespaces: [] });
});

test('an unknown topic is skipped silently on every child log and rewrites nothing', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  seedRootOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogCompaction('nope'), {
    compacted: [],
    namespaces: [{ namespace: 't1', compacted: [] }],
  });
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/orders').length, 10);
  // The skip was harmless: the real trigger still compacts afterwards.
  assert.deepEqual(bus.triggerAllNamespacesDurableLogCompaction().compacted, [
    't1/orders',
  ]);
});

test('bus without a durable log refuses; a bad actor refuses; an empty or non-string topic refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerAllNamespacesDurableLogCompaction(),
    /requires EventBusOptions.durableLogDir/,
  );
  const logged = new EventBus({ durableLogDir: freshDir() });
  logged.createNamespace('t1');
  assert.throws(
    () => logged.triggerAllNamespacesDurableLogCompaction(undefined, ''),
    RangeError,
  );
  assert.throws(
    () => logged.triggerAllNamespacesDurableLogCompaction('', 'ops'),
    /non-empty string/,
  );
  assert.throws(
    () => logged.triggerAllNamespacesDurableLogCompaction(42 as never),
    /non-empty string/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('the trigger is audited exactly once: actor and compacted topics per namespace, never record counts or byte totals', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedRootOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  for (let i = 0; i < 10; i++) t2.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  bus.triggerAllNamespacesDurableLogCompaction(undefined, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    topics: ['t1/orders', 't2/orders'],
    namespaces: [
      { namespace: 't1', topics: ['t1/orders'] },
      { namespace: 't2', topics: ['t2/orders'] },
    ],
  });
  assert.equal(JSON.stringify(audit(bus)).includes('bytes'), false);
  assert.equal(JSON.stringify(audit(bus)).includes('count'), false);
});

test('an immediate second trigger reports empty lists everywhere', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  seedRootOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogCompaction().compacted, [
    't1/orders',
  ]);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogCompaction(), {
    compacted: [],
    namespaces: [{ namespace: 't1', compacted: [] }],
  });
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/orders').length, 4);
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    topics: [],
    namespaces: [{ namespace: 't1', topics: [] }],
  });
});
