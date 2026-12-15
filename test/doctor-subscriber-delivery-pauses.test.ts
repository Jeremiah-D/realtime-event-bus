/**
 * Doctor `subscriber-delivery-pauses` check (EB-639): three
 * fault-isolation mechanisms pause a subscriber's delivery —
 * health-probe degradation (EB-18), handler fault-isolation
 * quarantine (EB-197), and the subscriber-side auto circuit breaker
 * (EB-215) — and none of them reached the doctor, so a bus whose
 * consumers were all quarantined still reported healthy until the
 * lag check noticed the queueing after the fact. This item grades
 * the live pause state: any fault pause warns (messages queue
 * behind it, nothing is refused — unlike shed-mode topic pauses),
 * absent/empty passes, and a deliberate operator `pauseSubscriber`
 * pause is never graded. Read-only: no new threshold, counter, or
 * autoRemediate action.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

/** Yields until the bus's scheduled microtask flush has run. */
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

const PASS_DETAIL =
  'no subscribers paused by fault isolation: no health-probe-degraded, quarantined, or breaker-tripped subscribers';

test('an old snapshot without the field passes (absent means none paused)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'subscriber-delivery-pauses');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, PASS_DETAIL);
  assert.equal(result.suggestion, 'none');
});

test('an empty pause list passes with the exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ subscriberDeliveryPauses: [] }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'subscriber-delivery-pauses');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, PASS_DETAIL);
  assert.equal(result.suggestion, 'none');
});

test('a health-probe-degraded subscriber warns and degrades the report', () => {
  const report = diagnoseBusHealth(
    baseInput({
      subscriberDeliveryPauses: [
        {
          subscriberId: 'sub-1',
          pattern: 'orders.*',
          kind: 'degraded',
          consecutiveFailures: 3,
          pendingMessages: 7,
        },
      ],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'subscriber-delivery-pauses');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '1 health-probe-degraded subscriber(s) (delivery paused, messages queueing): sub-1 (pattern "orders.*"): 3 consecutive failure(s), 7 pending message(s)',
  );
  assert.match(result.suggestion, /resume\(subId\)/);
  assert.match(result.suggestion, /getStats\(\)\.degradedSubscribers/);
  for (const c of report.checks) {
    if (c.name !== 'subscriber-delivery-pauses') assert.equal(c.status, 'pass', c.name);
  }
});

test('a quarantined subscriber warns with its own recovery', () => {
  const report = diagnoseBusHealth(
    baseInput({
      subscriberDeliveryPauses: [
        {
          subscriberId: 'sub-2',
          pattern: 'payments.*',
          kind: 'quarantined',
          consecutiveFailures: 5,
          pendingMessages: 2,
        },
      ],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'subscriber-delivery-pauses');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '1 quarantined subscriber(s) (delivery paused, messages queueing): sub-2 (pattern "payments.*"): 5 consecutive failure(s), 2 pending message(s)',
  );
  assert.match(result.suggestion, /resumeQuarantined\(subId\)/);
  assert.match(result.suggestion, /getStats\(\)\.quarantinedSubscribers/);
});

test('a breaker-tripped subscriber warns with its own recovery', () => {
  const report = diagnoseBusHealth(
    baseInput({
      subscriberDeliveryPauses: [
        {
          subscriberId: 'sub-3',
          pattern: 'alerts.*',
          kind: 'breaker-tripped',
          consecutiveFailures: 4,
          pendingMessages: 9,
        },
      ],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'subscriber-delivery-pauses');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '1 breaker-tripped subscriber(s) (delivery paused, messages queueing): sub-3 (pattern "alerts.*"): 4 consecutive failure(s), 9 pending message(s)',
  );
  assert.match(result.suggestion, /resumeSubscriber\(subId\)/);
  assert.match(result.suggestion, /getStats\(\)\.subscriberBreaker\.tripped/);
});

test('all three kinds group in kind order with every recovery named', () => {
  const report = diagnoseBusHealth(
    baseInput({
      subscriberDeliveryPauses: [
        { subscriberId: 'sub-b', pattern: 'b.*', kind: 'breaker-tripped', consecutiveFailures: 2, pendingMessages: 1 },
        { subscriberId: 'sub-d', pattern: 'd.*', kind: 'degraded', consecutiveFailures: 3, pendingMessages: 4 },
        { subscriberId: 'sub-q', pattern: 'q.*', kind: 'quarantined', consecutiveFailures: 5, pendingMessages: 6 },
        { subscriberId: 'sub-q2', pattern: 'q2.*', kind: 'quarantined' },
      ],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'subscriber-delivery-pauses');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '1 health-probe-degraded subscriber(s) (delivery paused, messages queueing): sub-d (pattern "d.*"): 3 consecutive failure(s), 4 pending message(s); ' +
      '2 quarantined subscriber(s) (delivery paused, messages queueing): sub-q (pattern "q.*"): 5 consecutive failure(s), 6 pending message(s); sub-q2 (pattern "q2.*"); ' +
      '1 breaker-tripped subscriber(s) (delivery paused, messages queueing): sub-b (pattern "b.*"): 2 consecutive failure(s), 1 pending message(s)',
  );
  assert.match(result.suggestion, /resume\(subId\)/);
  assert.match(result.suggestion, /resumeQuarantined\(subId\)/);
  assert.match(result.suggestion, /resumeSubscriber\(subId\)/);
});

test('the check sits immediately after maintenance-mode', () => {
  const names = diagnoseBusHealth(baseInput()).checks.map((c) => c.name);
  assert.equal(
    names.indexOf('subscriber-delivery-pauses'),
    names.indexOf('maintenance-mode') + 1,
  );
});

test('bus integration: operator pause alone passes; quarantine warns; resume clears', async (t) => {
  const bus = new EventBus();
  t.after(() => bus.close());
  let fail = true;
  const sub = bus.subscribe(
    'payments.created',
    () => {
      if (fail) throw new Error('boom');
    },
    { handlerFaultIsolation: { maxConsecutiveErrors: 2 } },
  );

  // A deliberate operator pause is not a fault: still pass.
  assert.equal(bus.pauseSubscriber(sub.id), true);
  assert.equal(check(bus.exportBusHealth(), 'subscriber-delivery-pauses').status, 'pass');
  assert.equal(bus.resumeSubscriber(sub.id), true);

  bus.publish('payments.created', { id: 1 });
  bus.publish('payments.created', { id: 2 });
  bus.publish('payments.created', { id: 3 });
  await flush();
  assert.equal(bus.getStats().quarantinedSubscribers, 1);
  const during = bus.exportBusHealth();
  assert.equal(during.status, 'degraded');
  const warned = check(during, 'subscriber-delivery-pauses');
  assert.equal(warned.status, 'warn');
  assert.equal(
    warned.detail,
    `1 quarantined subscriber(s) (delivery paused, messages queueing): ${sub.id} (pattern "payments.created"): 2 consecutive failure(s), 1 pending message(s)`,
  );

  fail = false;
  assert.equal(bus.resumeQuarantined(sub.id), true);
  await flush();
  const after = bus.exportBusHealth();
  assert.equal(after.status, 'healthy');
  assert.equal(check(after, 'subscriber-delivery-pauses').status, 'pass');
});

test('bus integration: breaker trip warns; resumeSubscriber clears', async (t) => {
  const bus = new EventBus();
  t.after(() => bus.close());
  bus.setSubscriberBreaker({ maxConsecutiveFailures: 2 });
  let fail = true;
  const sub = bus.subscribe('alerts.raised', () => {
    if (fail) throw new Error('boom');
  });

  bus.publish('alerts.raised', { id: 1 });
  bus.publish('alerts.raised', { id: 2 });
  bus.publish('alerts.raised', { id: 3 });
  await flush();
  assert.equal(bus.getStats().subscriberBreaker.tripped.length, 1);
  const during = bus.exportBusHealth();
  assert.equal(during.status, 'degraded');
  const warned = check(during, 'subscriber-delivery-pauses');
  assert.equal(warned.status, 'warn');
  assert.equal(
    warned.detail,
    `1 breaker-tripped subscriber(s) (delivery paused, messages queueing): ${sub.id} (pattern "alerts.raised"): 2 consecutive failure(s), 1 pending message(s)`,
  );

  fail = false;
  assert.equal(bus.resumeSubscriber(sub.id), true);
  await flush();
  const after = bus.exportBusHealth();
  assert.equal(after.status, 'healthy');
  assert.equal(check(after, 'subscriber-delivery-pauses').status, 'pass');
});

test('bus integration: health-probe degradation warns; resume clears', async (t) => {
  const bus = new EventBus();
  t.after(() => bus.close());
  let fail = true;
  const sub = bus.subscribe(
    'orders.created',
    () => {
      if (fail) throw new Error('boom');
    },
    { healthProbe: { maxConsecutiveFailures: 2 } },
  );

  bus.publish('orders.created', { id: 1 });
  bus.publish('orders.created', { id: 2 });
  bus.publish('orders.created', { id: 3 });
  await flush();
  assert.equal(bus.getStats().degradedSubscribers, 1);
  const during = bus.exportBusHealth();
  assert.equal(during.status, 'degraded');
  const warned = check(during, 'subscriber-delivery-pauses');
  assert.equal(warned.status, 'warn');
  assert.equal(
    warned.detail,
    `1 health-probe-degraded subscriber(s) (delivery paused, messages queueing): ${sub.id} (pattern "orders.created"): 2 consecutive failure(s), 1 pending message(s)`,
  );

  fail = false;
  assert.equal(bus.resume(sub.id), true);
  await flush();
  const after = bus.exportBusHealth();
  assert.equal(after.status, 'healthy');
  assert.equal(check(after, 'subscriber-delivery-pauses').status, 'pass');
});
