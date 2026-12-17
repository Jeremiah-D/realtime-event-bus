/**
 * Durable-log byte-bound read-back getter (EB-655).
 *
 * `getDurableLogMaxBytesPerTopic()` returns the live bus-global
 * per-topic byte budget — the constructor option (or a live
 * `setDurableLog` install), then whatever
 * `setDurableLogMaxBytesPerTopic` last installed — completing the
 * retention-bound read-back family EB-654 started (age / entry /
 * publish-dedup). `undefined` means no byte bound is configured
 * (count-only retention), including on a bus with no durable log,
 * which reads back `undefined` rather than throwing. Read-only: no
 * audit entry. There is no per-topic or per-namespace byte-bound
 * override, so the root reading is the complete effective bound.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-durable-max-bytes-readback-'));

test('unconfigured bus reads back undefined', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  assert.equal(bus.getDurableLogMaxBytesPerTopic(), undefined);
  bus.close();
});

test('constructor-configured byte bound reads back', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxBytesPerTopic: 65_536,
  });
  assert.equal(bus.getDurableLogMaxBytesPerTopic(), 65_536);
  bus.close();
});

test('read-back follows live revisions', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxBytesPerTopic: 65_536,
  });
  bus.setDurableLogMaxBytesPerTopic(4096, 'ops');
  assert.equal(bus.getDurableLogMaxBytesPerTopic(), 4096);
  bus.setDurableLogMaxBytesPerTopic(1_048_576, 'ops');
  assert.equal(bus.getDurableLogMaxBytesPerTopic(), 1_048_576);
  bus.close();
});

test('clearing with undefined reads back undefined again', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxBytesPerTopic: 65_536,
  });
  bus.setDurableLogMaxBytesPerTopic(undefined);
  assert.equal(bus.getDurableLogMaxBytesPerTopic(), undefined);
  bus.setDurableLogMaxBytesPerTopic(8192);
  assert.equal(bus.getDurableLogMaxBytesPerTopic(), 8192);
  bus.close();
});

test('same-value revision is a no-op and leaves the read-back unchanged', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxBytesPerTopic: 65_536,
  });
  bus.setDurableLogMaxBytesPerTopic(65_536);
  assert.equal(bus.getDurableLogMaxBytesPerTopic(), 65_536);
  assert.equal(
    bus.getSubscriptionAudit({ action: 'durable_log_max_bytes_revised' }).length,
    0,
  );
  bus.close();
});

test('bus with no durable log reads back undefined without throwing', () => {
  const bus = new EventBus();
  assert.equal(bus.getDurableLogMaxBytesPerTopic(), undefined);
  bus.close();
});

test('a live setDurableLog install is reflected in the read-back', () => {
  const bus = new EventBus();
  bus.setDurableLog(freshDir(), { maxBytesPerTopic: 32_768 });
  assert.equal(bus.getDurableLogMaxBytesPerTopic(), 32_768);
  bus.close();

  // An install that omits the byte budget leaves it unconfigured.
  const bare = new EventBus();
  bare.setDurableLog(freshDir());
  assert.equal(bare.getDurableLogMaxBytesPerTopic(), undefined);
  bare.close();
});

test('getter is read-only and produces no audit entries', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxBytesPerTopic: 65_536,
  });
  const count = () =>
    bus.getSubscriptionAudit({ action: 'durable_log_max_bytes_revised' }).length;
  bus.getDurableLogMaxBytesPerTopic();
  assert.equal(count(), 0);
  bus.setDurableLogMaxBytesPerTopic(4096);
  bus.getDurableLogMaxBytesPerTopic();
  assert.equal(count(), 1);
  bus.close();
});

test('illegal revisions throw and leave the read-back unchanged', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogMaxBytesPerTopic: 65_536,
  });
  for (const bad of [-1, 0, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(() => bus.setDurableLogMaxBytesPerTopic(bad), RangeError);
  }
  assert.equal(bus.getDurableLogMaxBytesPerTopic(), 65_536);
  bus.close();
});
