/**
 * Durable-log retention-bound read-back getters (EB-654).
 *
 * `getDurableLogMaxAgeMs()` / `getDurableLogMaxEntriesPerTopic()` /
 * `getDurableLogPublishDedupMaxEntries()` return the live root
 * (bus-global) durable-log bounds — the constructor options (or a
 * live `setDurableLog` install), then whatever the matching live
 * revision last installed — so operators can reconcile the effective
 * retention policy without replaying the audit log. The age and
 * entry bounds read `undefined` when unconfigured (count-only
 * retention / the log's 10000-entry default respectively); the
 * publish-dedup bound is always resolved (from the construction-time
 * `idempotencyMaxEntries`). Read-only: no audit entry, and per-topic
 * or per-namespace overrides never move the root readings.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-durable-retention-readback-'));

test('unconfigured bus reads back undefined, undefined, and the resolved dedup default', () => {
  const bus = new EventBus();
  assert.equal(bus.getDurableLogMaxAgeMs(), undefined);
  assert.equal(bus.getDurableLogMaxEntriesPerTopic(), undefined);
  assert.equal(bus.getDurableLogPublishDedupMaxEntries(), 10_000);
  bus.close();
});

test('publish-dedup read-back starts at the construction-time idempotency bound', () => {
  const bus = new EventBus({ idempotencyMaxEntries: 500 });
  assert.equal(bus.getDurableLogPublishDedupMaxEntries(), 500);
  // The in-memory window then evolves independently of the journal bound.
  bus.setIdempotency({ maxEntries: 900 });
  assert.equal(bus.getDurableLogPublishDedupMaxEntries(), 500);
  bus.close();
});

test('constructor-configured bounds read back', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxAgeMs: 4567,
    durableLogMaxEntriesPerTopic: 123,
    idempotencyMaxEntries: 789,
  });
  assert.equal(bus.getDurableLogMaxAgeMs(), 4567);
  assert.equal(bus.getDurableLogMaxEntriesPerTopic(), 123);
  assert.equal(bus.getDurableLogPublishDedupMaxEntries(), 789);
  bus.close();
});

test('read-backs follow live revisions of all three bounds', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxAgeMs: 4567,
    durableLogMaxEntriesPerTopic: 123,
    idempotencyMaxEntries: 789,
  });
  bus.setDurableLogMaxAgeMs(999, 'ops');
  bus.setDurableLogMaxEntriesPerTopic(55, 'ops');
  bus.setDurableLogPublishDedupMaxEntries(66, 'ops');
  assert.equal(bus.getDurableLogMaxAgeMs(), 999);
  assert.equal(bus.getDurableLogMaxEntriesPerTopic(), 55);
  assert.equal(bus.getDurableLogPublishDedupMaxEntries(), 66);
  bus.close();
});

test('clearing the age bound reads back undefined again', () => {
  const bus = new EventBus({ durableLogDir: freshDir(), durableLogMaxAgeMs: 4567 });
  bus.setDurableLogMaxAgeMs(undefined);
  assert.equal(bus.getDurableLogMaxAgeMs(), undefined);
  bus.setDurableLogMaxAgeMs(1000);
  assert.equal(bus.getDurableLogMaxAgeMs(), 1000);
  bus.close();
});

test('illegal revisions throw and leave every read-back unchanged', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxAgeMs: 4567,
    durableLogMaxEntriesPerTopic: 123,
    idempotencyMaxEntries: 789,
  });
  for (const bad of [-1, 0, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(() => bus.setDurableLogMaxAgeMs(bad), RangeError);
  }
  for (const bad of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(() => bus.setDurableLogMaxEntriesPerTopic(bad), RangeError);
    assert.throws(() => bus.setDurableLogPublishDedupMaxEntries(bad), RangeError);
  }
  assert.equal(bus.getDurableLogMaxAgeMs(), 4567);
  assert.equal(bus.getDurableLogMaxEntriesPerTopic(), 123);
  assert.equal(bus.getDurableLogPublishDedupMaxEntries(), 789);
  bus.close();
});

test('per-topic and per-namespace overrides do not move the root read-backs', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxAgeMs: 4567,
    durableLogMaxEntriesPerTopic: 123,
    idempotencyMaxEntries: 789,
  });
  bus.createNamespace('t1');
  bus.setTopicDurableLogMaxAgeMs('orders', 111);
  bus.setTopicDurableLogMaxEntriesPerTopic('orders', 22);
  bus.reviseNamespaceDurableLogMaxAgeMs('t1', 333);
  bus.reviseNamespaceDurableLogPublishDedupMaxEntries('t1', 444);
  assert.equal(bus.getDurableLogMaxAgeMs(), 4567);
  assert.equal(bus.getDurableLogMaxEntriesPerTopic(), 123);
  assert.equal(bus.getDurableLogPublishDedupMaxEntries(), 789);
  bus.close();
});

test('getters are read-only and produce no audit entries', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxAgeMs: 4567,
    durableLogMaxEntriesPerTopic: 123,
    idempotencyMaxEntries: 789,
  });
  const counts = () => [
    bus.getSubscriptionAudit({ action: 'retention_updated' }).length,
    bus.getSubscriptionAudit({ action: 'durable_log_max_entries_revised' }).length,
    bus.getSubscriptionAudit({ action: 'durable_log_publish_dedup_max_entries_revised' }).length,
  ];
  bus.getDurableLogMaxAgeMs();
  bus.getDurableLogMaxEntriesPerTopic();
  bus.getDurableLogPublishDedupMaxEntries();
  assert.deepEqual(counts(), [0, 0, 0]);
  bus.setDurableLogMaxAgeMs(999);
  bus.setDurableLogMaxEntriesPerTopic(55);
  bus.setDurableLogPublishDedupMaxEntries(66);
  bus.getDurableLogMaxAgeMs();
  bus.getDurableLogMaxEntriesPerTopic();
  bus.getDurableLogPublishDedupMaxEntries();
  assert.deepEqual(counts(), [1, 1, 1]);
  bus.close();
});

test('a live setDurableLog install is reflected in the read-backs', () => {
  const bus = new EventBus();
  bus.setDurableLog(freshDir(), {
    maxAgeMs: 6543,
    maxEntriesPerTopic: 321,
    publishDedupMaxEntries: 210,
  });
  assert.equal(bus.getDurableLogMaxAgeMs(), 6543);
  assert.equal(bus.getDurableLogMaxEntriesPerTopic(), 321);
  assert.equal(bus.getDurableLogPublishDedupMaxEntries(), 210);
  bus.close();

  // An install that omits the entry budget leaves it unconfigured:
  // undefined, i.e. the log's own 10000-entry default governs.
  const bare = new EventBus();
  bare.setDurableLog(freshDir());
  assert.equal(bare.getDurableLogMaxAgeMs(), undefined);
  assert.equal(bare.getDurableLogMaxEntriesPerTopic(), undefined);
  assert.equal(bare.getDurableLogPublishDedupMaxEntries(), 10_000);
  bare.close();
});
