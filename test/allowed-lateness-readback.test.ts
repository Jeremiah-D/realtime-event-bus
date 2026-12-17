/**
 * Bus-level default allowed-lateness read-back (EB-653).
 *
 * `getAllowedLatenessMs()` returns the live bus-wide default grace
 * for event-time watermark tracking — the constructor's
 * `EventBusOptions.allowedLatenessMs` (0 when unconfigured, never
 * `undefined`), then whatever `setAllowedLatenessMs` (EB-324) last
 * installed. Read-only: no audit entry, and per-topic overrides
 * (`setTopicAllowedLateness`, EB-59) never move the bus-level
 * reading, so operators can audit the effective default without
 * replaying the `allowed_lateness_revised` audit log.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'allowed_lateness_revised' });

test('unconfigured bus reads back the resolved default 0', () => {
  const bus = new EventBus();
  assert.equal(bus.getAllowedLatenessMs(), 0);
  bus.close();
});

test('constructor-configured value reads back', () => {
  const bus = new EventBus({ allowedLatenessMs: 1500 });
  assert.equal(bus.getAllowedLatenessMs(), 1500);
  bus.close();
});

test('read-back follows live revisions, including back to 0', () => {
  const bus = new EventBus({ allowedLatenessMs: 1000 });
  bus.setAllowedLatenessMs(250, 'ops');
  assert.equal(bus.getAllowedLatenessMs(), 250);
  bus.setAllowedLatenessMs(0);
  assert.equal(bus.getAllowedLatenessMs(), 0);
  bus.close();
});

test('illegal revision throws and leaves the read-back unchanged', () => {
  const bus = new EventBus({ allowedLatenessMs: 1000 });
  for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY, undefined]) {
    assert.throws(() => bus.setAllowedLatenessMs(bad as never), RangeError);
    assert.equal(bus.getAllowedLatenessMs(), 1000);
  }
  bus.close();
});

test('per-topic override does not move the bus-level read-back', () => {
  const bus = new EventBus({ allowedLatenessMs: 1000 });
  bus.setTopicAllowedLateness('orders.*', 5000);
  assert.equal(bus.getAllowedLatenessMs(), 1000);
  bus.clearTopicAllowedLateness('orders.*');
  assert.equal(bus.getAllowedLatenessMs(), 1000);
  bus.close();
});

test('getter is read-only and produces no audit entry', () => {
  const bus = new EventBus({ allowedLatenessMs: 1000 });
  bus.getAllowedLatenessMs();
  bus.getAllowedLatenessMs();
  assert.equal(audit(bus).length, 0);
  bus.setAllowedLatenessMs(2000);
  bus.getAllowedLatenessMs();
  assert.equal(audit(bus).length, 1);
  bus.close();
});

test('read-back agrees with the watermark derivation in stats', () => {
  const bus = new EventBus();
  bus.setAllowedLatenessMs(300);
  bus.publish('t', 'peak', { eventTime: 5000 });
  const row = bus.getStats().topics.find((t) => t.topic === 't');
  assert.ok(row !== undefined);
  assert.equal(row.watermark, 5000 - bus.getAllowedLatenessMs());
  bus.close();
});
