/**
 * Fan-out pressure budget / chunk size read-back getters (EB-650).
 *
 * Both knobs are construction-configurable and live-revisable
 * (`maxPendingMessages` EB-156, `fanOutChunkSize` EB-150/EB-320), but
 * until now the live effective value had no read-back surface — stats
 * only expose the consequence counters (`pendingPressure`,
 * `fanOutYields`), so confirming a retune meant replaying the audit
 * log. `getMaxPendingMessages()` / `getFanOutChunkSize()` return the
 * live value verbatim: `undefined` for unlimited / fully-synchronous
 * (including a spelled-out `Infinity` chunk size, which is stored
 * normalized and never returned), `0` for the shed-everything budget.
 * Read-only: no audit, no side effects, and neither getter changes
 * the knobs' validation, normalization, or audit semantics.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';

test('unconfigured bus reads back undefined for both knobs', () => {
  const bus = new EventBus();
  assert.equal(bus.getMaxPendingMessages(), undefined);
  assert.equal(bus.getFanOutChunkSize(), undefined);
});

test('constructor values read back exactly; Infinity chunk size reads undefined', () => {
  const bus = new EventBus({ maxPendingMessages: 100_000, fanOutChunkSize: 64 });
  assert.equal(bus.getMaxPendingMessages(), 100_000);
  assert.equal(bus.getFanOutChunkSize(), 64);
  const sync = new EventBus({ fanOutChunkSize: Infinity });
  assert.equal(sync.getFanOutChunkSize(), undefined);
});

test('live revisions are followed by the read-back', () => {
  const bus = new EventBus({ maxPendingMessages: 10, fanOutChunkSize: 2 });
  bus.setMaxPendingMessages(25);
  assert.equal(bus.getMaxPendingMessages(), 25);
  bus.setFanOutChunkSize({ fanOutChunkSize: 8 });
  assert.equal(bus.getFanOutChunkSize(), 8);
  // A knob enabled live on a bus constructed without one reads back too.
  const bare = new EventBus();
  bare.setMaxPendingMessages(3);
  bare.setFanOutChunkSize({ fanOutChunkSize: 4 });
  assert.equal(bare.getMaxPendingMessages(), 3);
  assert.equal(bare.getFanOutChunkSize(), 4);
});

test('clearing the pressure budget reads back undefined again', () => {
  const bus = new EventBus({ maxPendingMessages: 10 });
  bus.setMaxPendingMessages(undefined);
  assert.equal(bus.getMaxPendingMessages(), undefined);
});

test('revising the chunk size to Infinity reads back undefined, never Infinity', () => {
  const bus = new EventBus({ fanOutChunkSize: 2 });
  bus.setFanOutChunkSize({ fanOutChunkSize: Infinity });
  assert.equal(bus.getFanOutChunkSize(), undefined);
});

test('zero budget reads back 0 and sheds what would queue', () => {
  const bus = new EventBus({ maxPendingMessages: 0 });
  assert.equal(bus.getMaxPendingMessages(), 0);
  bus.subscribe('t', () => {});
  assert.equal(bus.publish('t', 'x'), 0);
  assert.equal(bus.getStats().pendingPressure, 1);
  // The read-back still says 0 — not collapsed into unlimited.
  assert.equal(bus.getMaxPendingMessages(), 0);
});

test('illegal revisions throw RangeError and leave the read-back unchanged', () => {
  const bus = new EventBus({ maxPendingMessages: 10, fanOutChunkSize: 2 });
  for (const bad of [-1, 1.5, Number.NaN]) {
    assert.throws(() => bus.setMaxPendingMessages(bad), RangeError);
    assert.equal(bus.getMaxPendingMessages(), 10);
  }
  for (const bad of [0, -1, 1.5, Number.NaN]) {
    assert.throws(() => bus.setFanOutChunkSize({ fanOutChunkSize: bad }), RangeError);
    assert.equal(bus.getFanOutChunkSize(), 2);
  }
});

test('getters are read-only: no audit rows, no state movement', () => {
  const bus = new EventBus({ maxPendingMessages: 10, fanOutChunkSize: 2 });
  const before = bus.getSubscriptionAudit().length;
  assert.equal(bus.getMaxPendingMessages(), 10);
  assert.equal(bus.getFanOutChunkSize(), 2);
  assert.equal(bus.getMaxPendingMessages(), 10);
  assert.equal(bus.getFanOutChunkSize(), 2);
  assert.equal(bus.getSubscriptionAudit().length, before);
  assert.equal(
    bus.getSubscriptionAudit({ action: 'fan_out_chunk_size_revised' }).length,
    0,
  );
});
