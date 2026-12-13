/**
 * Manual durable-log compaction trigger for the whole log at once
 * (EB-629): `triggerAllDurableLogCompaction(topic?, actor?)` rewrites
 * the live file of one topic — or of every topic with live records
 * when no topic is given — on the root log first, then on each
 * namespace child log in registration order, the one-call combination
 * of the root trigger (EB-573) and the namespace trigger (EB-577),
 * audited once as `durable_log_all_compaction_triggered` with the
 * compacted topics overall and per log, never record counts or byte
 * totals. A namespace registered before the durable log was enabled
 * has no child log and is skipped, its topics having fallen back to
 * the root log, which the root pass already covers. A bus with no
 * durable log refuses fail-closed.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-all-compaction-trigger-'));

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
  bus.getSubscriptionAudit({ action: 'durable_log_all_compaction_triggered' });

/** One namespace's child log object. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

/** Publishes ten records to the root topic and to each namespace's orders topic. */
function seedOverBounds(bus: EventBus): void {
  for (let i = 0; i < 10; i++) bus.publish('root', i);
}

test('one trigger compacts the root log and every namespace child log, each keeping exactly the newest records', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  for (let i = 0; i < 10; i++) t2.publish('orders', i);
  // Tightening alone compacts nothing (EB-322) on any log.
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/orders').length, 10);
  assert.equal(linesIn(childDir(dir, 't2'), 't2/orders').length, 10);
  assert.deepEqual(bus.triggerAllDurableLogCompaction(), {
    compacted: ['root', 't1/orders', 't2/orders'],
    root: { compacted: ['root'] },
    namespaces: [
      { namespace: 't1', compacted: ['t1/orders'] },
      { namespace: 't2', compacted: ['t2/orders'] },
    ],
  });
  assert.equal(linesIn(dir, 'root').length, 4);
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

test('a topic filter compacts only that topic, on whichever log holds it', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  const t2 = bus.createNamespace('t2');
  seedOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  for (let i = 0; i < 10; i++) t2.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  // A namespaced topic matches only its own child log; the root log
  // and the sibling namespace compact nothing for it.
  assert.deepEqual(bus.triggerAllDurableLogCompaction('t1/orders'), {
    compacted: ['t1/orders'],
    root: { compacted: [] },
    namespaces: [
      { namespace: 't1', compacted: ['t1/orders'] },
      { namespace: 't2', compacted: [] },
    ],
  });
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/orders').length, 4);
  assert.equal(linesIn(childDir(dir, 't2'), 't2/orders').length, 10);
  // A root topic matches only the root log.
  assert.deepEqual(bus.triggerAllDurableLogCompaction('root'), {
    compacted: ['root'],
    root: { compacted: ['root'] },
    namespaces: [
      { namespace: 't1', compacted: [] },
      { namespace: 't2', compacted: [] },
    ],
  });
  assert.equal(linesIn(dir, 'root').length, 4);
  assert.equal(linesIn(childDir(dir, 't2'), 't2/orders').length, 10);
});

test('a namespace registered before the durable log was enabled is skipped and covered by the root pass', () => {
  const dir = freshDir();
  const bus = new EventBus({});
  const early = bus.createNamespace('early');
  bus.setDurableLog(dir);
  const late = bus.createNamespace('late');
  seedOverBounds(bus);
  for (let i = 0; i < 10; i++) early.publish('orders', i);
  for (let i = 0; i < 10; i++) late.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  const result = bus.triggerAllDurableLogCompaction();
  // `early` has no child log and no namespaces entry; its topic fell
  // back to the root log and compacts in the root pass instead.
  assert.deepEqual([...result.root.compacted].sort(), ['early/orders', 'root']);
  assert.deepEqual(result.namespaces, [
    { namespace: 'late', compacted: ['late/orders'] },
  ]);
  assert.deepEqual(
    [...result.compacted].sort(),
    ['early/orders', 'late/orders', 'root'],
  );
  assert.equal(linesIn(dir, 'early/orders').length, 4);
  assert.equal(linesIn(childDir(dir, 'late'), 'late/orders').length, 4);
});

test('in-bounds topics are skipped unrewritten on every log while over-bounds topics compact', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  seedOverBounds(bus);
  bus.publish('small', 0);
  bus.publish('small', 1);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  t1.publish('small', 0);
  t1.publish('small', 1);
  bus.setDurableLogMaxEntriesPerTopic(4);
  const rootSmallBytes = bytesIn(dir, 'small');
  const childSmallBytes = bytesIn(childDir(dir, 't1'), 't1/small');
  assert.deepEqual(bus.triggerAllDurableLogCompaction(), {
    compacted: ['root', 't1/orders'],
    root: { compacted: ['root'] },
    namespaces: [{ namespace: 't1', compacted: ['t1/orders'] }],
  });
  assert.equal(bytesIn(dir, 'small'), rootSmallBytes);
  assert.equal(bytesIn(childDir(dir, 't1'), 't1/small'), childSmallBytes);
  assert.equal(linesIn(dir, 'small').length, 2);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/small').length, 2);
});

test('a bus with no namespaces still runs the root pass with an empty namespaces list', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  seedOverBounds(bus);
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.deepEqual(bus.triggerAllDurableLogCompaction(), {
    compacted: ['root'],
    root: { compacted: ['root'] },
    namespaces: [],
  });
  assert.equal(linesIn(dir, 'root').length, 4);
  assert.deepEqual(audit(bus)[0].detail, {
    topics: ['root'],
    root: { topics: ['root'] },
    namespaces: [],
  });
});

test('an unknown topic is skipped silently on every log and rewrites nothing', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  seedOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.deepEqual(bus.triggerAllDurableLogCompaction('nope'), {
    compacted: [],
    root: { compacted: [] },
    namespaces: [{ namespace: 't1', compacted: [] }],
  });
  assert.equal(linesIn(dir, 'root').length, 10);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/orders').length, 10);
  // The skip was harmless: the real trigger still compacts afterwards.
  assert.deepEqual(bus.triggerAllDurableLogCompaction().compacted, [
    'root',
    't1/orders',
  ]);
});

test('bus without a durable log refuses; a bad actor refuses; an empty or non-string topic refuses; no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.triggerAllDurableLogCompaction(),
    /requires EventBusOptions.durableLogDir/,
  );
  const logged = new EventBus({ durableLogDir: freshDir() });
  logged.createNamespace('t1');
  assert.throws(() => logged.triggerAllDurableLogCompaction(undefined, ''), RangeError);
  assert.throws(
    () => logged.triggerAllDurableLogCompaction('', 'ops'),
    /non-empty string/,
  );
  assert.throws(
    () => logged.triggerAllDurableLogCompaction(42 as never),
    /non-empty string/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(logged).length, 0);
});

test('the trigger is audited exactly once: actor and compacted topics per log, never record counts or byte totals', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  seedOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  bus.triggerAllDurableLogCompaction(undefined, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    topics: ['root', 't1/orders'],
    root: { topics: ['root'] },
    namespaces: [{ namespace: 't1', topics: ['t1/orders'] }],
  });
  assert.equal(JSON.stringify(audit(bus)).includes('bytes'), false);
  assert.equal(JSON.stringify(audit(bus)).includes('count'), false);
});

test('an immediate second trigger reports empty lists everywhere', () => {
  const dir = freshDir();
  const bus = new EventBus({ durableLogDir: dir });
  const t1 = bus.createNamespace('t1');
  seedOverBounds(bus);
  for (let i = 0; i < 10; i++) t1.publish('orders', i);
  bus.setDurableLogMaxEntriesPerTopic(4);
  assert.deepEqual(bus.triggerAllDurableLogCompaction().compacted, [
    'root',
    't1/orders',
  ]);
  assert.deepEqual(bus.triggerAllDurableLogCompaction(), {
    compacted: [],
    root: { compacted: [] },
    namespaces: [{ namespace: 't1', compacted: [] }],
  });
  assert.equal(linesIn(dir, 'root').length, 4);
  assert.equal(linesIn(childDir(dir, 't1'), 't1/orders').length, 4);
  assert.equal(audit(bus).length, 2);
  assert.deepEqual(audit(bus)[1].detail, {
    topics: [],
    root: { topics: [] },
    namespaces: [{ namespace: 't1', topics: [] }],
  });
});
