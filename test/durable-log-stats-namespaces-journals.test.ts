/**
 * Per-namespace durable-log side-journal line counts in `getStats()`
 * (EB-640), the journal-growth half of the EB-587 segment row.
 *
 * `getStats().durableLog.namespaces` already carried one row per
 * registered namespace with the child log's segment/retention counts
 * (EB-587) and corrupt counts (EB-636); this item adds the child
 * log's three side-journal line counts — `offsetEntries` /
 * `dedupEntries` / `publishDedupEntries` — the line totals that drive
 * each journal's compaction trigger, so a tenant's journal growth is
 * visible per tenant before the trigger fires instead of only in the
 * root log's aggregates. The root row's same three fields (carried by
 * the stats spread since the journals shipped) are now declared on
 * `BusStats['durableLog']` so typed readers can see them. A namespace
 * with no child log reports zeros; the field is omitted when no
 * namespace is registered. Pure read-only snapshot: no journal
 * format, compaction threshold, getter, endpoint, or audit change.
 *
 * Routing honesty: subscriber-dedup sightings journal to the
 * subscriber's own (child) log, while group-offset commits and
 * publish-dedup claims journal to the single root log (identities are
 * namespaced by concrete topic) — so through the bus API a child
 * log's offset/publish-dedup counts normally stay at whatever its
 * on-disk journals recovered with. The row mirrors the child log's
 * own stats either way, which is what these tests pin (direct child
 * journal appends for the root-routed journals, a real namespaced
 * subscriber for the child-routed one).
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, type BusStats } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-ns-journal-stats-'));

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

/** One namespace's child log. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

/** The three journal counts of a namespaces snapshot row. */
const rowJournals = (
  row: NonNullable<NonNullable<BusStats['durableLog']>['namespaces']>[string],
) => ({
  offsetEntries: row.offsetEntries,
  dedupEntries: row.dedupEntries,
  publishDedupEntries: row.publishDedupEntries,
});

/** The three journal counts of a log's own stats. */
const logJournals = (log: DurableTopicLog) => {
  const s = log.stats();
  return {
    offsetEntries: s.offsetEntries,
    dedupEntries: s.dedupEntries,
    publishDedupEntries: s.publishDedupEntries,
  };
};

test('child offset commits appear per namespace and mirror the child log; sibling and root do not move', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  childLog(bus, 't1').appendOffset('workers', 't1/orders', 1, 1000);
  childLog(bus, 't1').appendOffset('workers', 't1/orders', 2, 1001);
  childLog(bus, 't1').appendOffset('workers', 't1/payments', 1, 1002);

  const durableLog = bus.getStats().durableLog!;
  assert.deepEqual(rowJournals(durableLog.namespaces!.t1), {
    offsetEntries: 3,
    dedupEntries: 0,
    publishDedupEntries: 0,
  });
  assert.deepEqual(rowJournals(durableLog.namespaces!.t1), logJournals(childLog(bus, 't1')));
  assert.deepEqual(rowJournals(durableLog.namespaces!.t2), {
    offsetEntries: 0,
    dedupEntries: 0,
    publishDedupEntries: 0,
  });
  assert.equal(durableLog.offsetEntries, 0);
});

test('child subscriber-dedup and publish-dedup journal lines appear per namespace', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.createNamespace('t1');
  const child = childLog(bus, 't1');
  child.appendDedup({ consumer: 'w1', topic: 't1/orders', messageId: 'm1', at: 1000 });
  child.appendDedup({ consumer: 'w1', topic: 't1/orders', messageId: 'm2', at: 1001 });
  child.appendPublishDedup({ topic: 't1/orders', messageId: 'p1', at: 1002 });

  const durableLog = bus.getStats().durableLog!;
  assert.deepEqual(rowJournals(durableLog.namespaces!.t1), {
    offsetEntries: 0,
    dedupEntries: 2,
    publishDedupEntries: 1,
  });
  assert.deepEqual(rowJournals(durableLog.namespaces!.t1), logJournals(child));
});

test('a namespaced subscriber dedup sighting journals to the child log and shows in its row', async () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  const t1 = bus.createNamespace('t1');
  bus.createNamespace('t2');
  t1.subscribe('orders', () => {}, { deduplicateMessages: { consumerId: 'worker-1' } });
  t1.publish('orders', { id: 1 }, { messageId: 'm1' });
  t1.publish('orders', { id: 2 }, { messageId: 'm2' });
  await flush();

  const durableLog = bus.getStats().durableLog!;
  assert.equal(durableLog.namespaces!.t1.dedupEntries, 2);
  assert.equal(durableLog.namespaces!.t2.dedupEntries, 0);
  assert.equal(durableLog.dedupEntries, 0);
});

test('root journal counts are declared and unchanged by namespace rows', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.createNamespace('t1');
  bus.commitOffset('workers', 'jobs.email', 1);
  bus.subscribe('jobs.email', () => {});
  bus.publishIdempotent('jobs.email', { id: 1 }, { messageId: 'm1' });

  const durableLog = bus.getStats().durableLog!;
  // Offset commits and publish-dedup claims journal to the root log.
  assert.equal(durableLog.offsetEntries, 1);
  assert.equal(durableLog.publishDedupEntries, 1);
  assert.equal(durableLog.dedupEntries, 0);
  assert.deepEqual(rowJournals(durableLog.namespaces!.t1), {
    offsetEntries: 0,
    dedupEntries: 0,
    publishDedupEntries: 0,
  });
});

test('no namespace registered: durableLog has no namespaces field but keeps root journal counts', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.commitOffset('workers', 'jobs.email', 1);
  const durableLog = bus.getStats().durableLog!;
  assert.equal('namespaces' in durableLog, false);
  assert.equal(durableLog.offsetEntries, 1);
});

test('a namespace registered before the durable log was enabled reports journal zeros', () => {
  const bus = new EventBus({});
  bus.createNamespace('t1');
  bus.setDurableLog(freshDir());
  assert.equal(
    (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> }).namespaceLogs.has('t1'),
    false,
  );
  assert.deepEqual(rowJournals(bus.getStats().durableLog!.namespaces!.t1), {
    offsetEntries: 0,
    dedupEntries: 0,
    publishDedupEntries: 0,
  });
});

test('the row key set is exact and mutating the snapshot does not move live counts', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.createNamespace('t1');
  childLog(bus, 't1').appendOffset('workers', 't1/orders', 1, 1000);

  const durableLog = bus.getStats().durableLog!;
  assert.deepEqual(Object.keys(durableLog.namespaces!.t1).sort(), [
    'archived',
    'bytes',
    'corruptArchives',
    'corruptLines',
    'corruptSegments',
    'dedupEntries',
    'entries',
    'keyTtlEvicted',
    'offloadFailed',
    'offloadUploaded',
    'offsetEntries',
    'publishDedupEntries',
    'retentionEvicted',
    's3ReadbackBytes',
    's3ReadbackCacheHits',
    's3Readbacks',
    'segments',
    'topics',
  ]);
  durableLog.namespaces!.t1.offsetEntries = 99;
  assert.equal(bus.getStats().durableLog!.namespaces!.t1.offsetEntries, 1);
});

test('delete and re-register recovers the child journals and the row follows the child log', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.createNamespace('t1');
  const child = childLog(bus, 't1');
  child.appendOffset('workers', 't1/orders', 1, 1000);
  child.appendDedup({ consumer: 'w1', topic: 't1/orders', messageId: 'm1', at: 1001 });
  child.appendPublishDedup({ topic: 't1/orders', messageId: 'p1', at: 1002 });
  assert.deepEqual(rowJournals(bus.getStats().durableLog!.namespaces!.t1), {
    offsetEntries: 1,
    dedupEntries: 1,
    publishDedupEntries: 1,
  });

  bus.deleteNamespace('t1');
  assert.equal(bus.getStats().durableLog!.namespaces, undefined);
  bus.createNamespace('t1');
  // Re-registration recovers the on-disk child journals, so the row
  // reports the recovered counts, identical to the reopened child log.
  assert.deepEqual(rowJournals(bus.getStats().durableLog!.namespaces!.t1), {
    offsetEntries: 1,
    dedupEntries: 1,
    publishDedupEntries: 1,
  });
  assert.deepEqual(
    rowJournals(bus.getStats().durableLog!.namespaces!.t1),
    logJournals(childLog(bus, 't1')),
  );
});
