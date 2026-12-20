/**
 * Doctor `delivery-window-overlong` check (EB-643): a delivery
 * window (EB-230) whose oldest held message is past the
 * subscriber's `maxHoldMs` refuses every new arrival fail-closed
 * until the window opens. That live rejection sat in
 * `getStats().deliveryWindow` where the doctor never read it, so a
 * bus actively refusing traffic for a windowed subscriber still
 * reported healthy. This item consumes the aggregate counters in
 * the diagnosis: any overlong held message fails (same level as a
 * shed-mode paused topic / open circuit breaker), held-but-not-
 * overlong passes as the normal closed-window hold, and the
 * cumulative rejected count is evidence only, so the check
 * self-clears when the hold flushes. Read-only: no window
 * widening, no autoRemediate flush of someone else's hold.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

function check(report: { checks: Array<{ name: string }> }, name: string) {
  const found = report.checks.find((c) => c.name === name);
  assert.ok(found, `expected a "${name}" check`);
  return found as { name: string; status: string; detail: string; suggestion: string };
}

/** Minimal valid DoctorInput for direct fault injection into diagnoseBusHealth. */
function baseInput(overrides: Partial<DoctorInput> = {}): DoctorInput {
  return {
    at: 1_000,
    aliases: [],
    slowestSubscribers: [],
    lagWatermarks: [],
    breachingSubscribers: [],
    lagThresholdMs: new Map(),
    dlqBacklog: [],
    groupLag: [],
    groupLagThresholdFor: () => 100,
    consumerGroups: [],
    namespaces: undefined,
    durableLog: undefined,
    ...overrides,
  };
}

/** Aggregate delivery-window counters, all zero unless overridden. */
function deliveryWindow(
  overrides: Partial<NonNullable<DoctorInput['deliveryWindow']>> = {},
): NonNullable<DoctorInput['deliveryWindow']> {
  return {
    heldMessages: 0,
    overlongMessages: 0,
    heldTotal: 0,
    flushedMessages: 0,
    rejectedMessages: 0,
    ...overrides,
  };
}

test('an old snapshot without the field passes (absent means all zero)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'delivery-window-overlong');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no delivery-window holds past maxHoldMs: 0 held message(s) behind closed windows, 0 overlong, 0 rejected since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('all counters zero passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ deliveryWindow: deliveryWindow() }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'delivery-window-overlong');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no delivery-window holds past maxHoldMs: 0 held message(s) behind closed windows, 0 overlong, 0 rejected since start',
  );
});

test('held but not overlong passes: the normal closed-window hold', () => {
  const report = diagnoseBusHealth(
    baseInput({ deliveryWindow: deliveryWindow({ heldMessages: 5, heldTotal: 9 }) }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'delivery-window-overlong');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no delivery-window holds past maxHoldMs: 5 held message(s) behind closed windows, 0 overlong, 0 rejected since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('overlong held messages fail with exact detail (arrivals being refused)', () => {
  const report = diagnoseBusHealth(
    baseInput({
      deliveryWindow: deliveryWindow({
        heldMessages: 3,
        overlongMessages: 2,
        heldTotal: 10,
        rejectedMessages: 4,
      }),
    }),
  );
  assert.equal(report.status, 'critical');
  const result = check(report, 'delivery-window-overlong');
  assert.equal(result.status, 'fail');
  assert.equal(
    result.detail,
    'delivery-window max-hold exceeded: 2 overlong held message(s) past maxHoldMs (3 held total) — new arrivals are being refused fail-closed until the window opens (4 rejected since start)',
  );
});

test('the fail suggestion names both operator remedies', () => {
  const report = diagnoseBusHealth(
    baseInput({ deliveryWindow: deliveryWindow({ heldMessages: 1, overlongMessages: 1 }) }),
  );
  const result = check(report, 'delivery-window-overlong');
  assert.equal(result.status, 'fail');
  assert.match(result.suggestion, /setDeliveryWindow\(subId, \.\.\.\)/);
  assert.match(result.suggestion, /flushDeliveryWindows\(\)/);
  assert.match(result.suggestion, /getStats\(\)\.deliveryWindow/);
});

test('cumulative rejections alone pass once nothing is overlong (evidence, not criterion)', () => {
  const report = diagnoseBusHealth(
    baseInput({
      deliveryWindow: deliveryWindow({ heldMessages: 0, rejectedMessages: 7, flushedMessages: 3 }),
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'delivery-window-overlong');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no delivery-window holds past maxHoldMs: 0 held message(s) behind closed windows, 0 overlong, 7 rejected since start',
  );
});

test('the check sits after subscriber-delivery-pauses in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 30);
  assert.equal(
    names.indexOf('delivery-window-overlong'),
    names.indexOf('subscriber-delivery-pauses') + 1,
  );
  assert.equal(
    names.indexOf('cluster-bridge-connectivity'),
    names.indexOf('delivery-window-overlong') + 1,
  );
});

test('bus integration: max-hold overlong fails critical, window-open flush clears', async () => {
  // 2026-10-25 is a Sunday; 2026-10-26 is a Monday.
  const sun = (h: number, m = 0) => Date.UTC(2026, 9, 25, h, m);
  const mon = (h: number, m = 0) => Date.UTC(2026, 9, 26, h, m);
  const clock = { nowMs: sun(10), now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now });
  const received: unknown[] = [];
  bus.subscribe('market.**', (msg) => received.push(msg.payload), {
    deliveryWindows: {
      windows: [{ start: '09:00', end: '17:00', days: [1, 2, 3, 4, 5] }],
      maxHoldMs: 60_000,
    },
  });
  assert.equal(bus.publish('market.btc', 1), 1);
  await flush();
  // Held behind the closed Sunday window, not yet overlong: pass.
  let report = bus.exportBusHealth();
  assert.equal(check(report, 'delivery-window-overlong').status, 'pass');

  clock.nowMs = sun(10, 2);
  assert.equal(bus.publish('market.eth', 2), 0);
  await flush();
  assert.equal(bus.getStats().deliveryWindow.overlongMessages, 1);
  report = bus.exportBusHealth();
  assert.equal(report.status, 'critical');
  const failed = check(report, 'delivery-window-overlong');
  assert.equal(failed.status, 'fail');
  assert.equal(
    failed.detail,
    'delivery-window max-hold exceeded: 1 overlong held message(s) past maxHoldMs (1 held total) — new arrivals are being refused fail-closed until the window opens (1 rejected since start)',
  );

  clock.nowMs = mon(9);
  assert.equal(bus.flushDeliveryWindows(), 1);
  await flush();
  assert.deepEqual(received, [1]);
  report = bus.exportBusHealth();
  const cleared = check(report, 'delivery-window-overlong');
  assert.equal(cleared.status, 'pass');
  assert.equal(
    cleared.detail,
    'no delivery-window holds past maxHoldMs: 0 held message(s) behind closed windows, 0 overlong, 1 rejected since start',
  );
});
