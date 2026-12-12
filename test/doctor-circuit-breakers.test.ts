/**
 * Doctor `circuit-breakers` check (EB-622): the live per-topic publish
 * circuit breakers EB-116 snapshots into `getStats().circuitBreakers`
 * were invisible to the health report — a topic whose breaker was open
 * had its publishes fast-fail refused while `exportBusHealth()` still
 * reported healthy. This item consumes the snapshot in the diagnosis:
 * any `open` breaker fails (publishes are being refused right now), any
 * `half-open` breaker warns (the gate is probing the downstream), all
 * `closed` (or none configured, or the field absent on an old snapshot)
 * passes. Grading reads the live state only — the cumulative
 * `circuitBreakerTrips` counter is never the criterion, so a breaker
 * that tripped and recovered does not fail forever. Still read-only,
 * no new threshold, no autoRemediate repair.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, type CircuitBreakerStat } from '../src/bus.ts';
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

/** One publish circuit breaker row, closed with no rejections unless overridden. */
function breaker(overrides: Partial<CircuitBreakerStat> = {}): CircuitBreakerStat {
  return { topic: 'orders', state: 'closed', rejectedMessages: 0, ...overrides };
}

test('no breakers configured passes', () => {
  const report = diagnoseBusHealth(baseInput({ circuitBreakers: [] }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'circuit-breakers');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, 'no publish circuit breakers configured');
  assert.equal(result.suggestion, 'none');
});

test('an old snapshot without the field passes (absent means none configured)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'circuit-breakers');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, 'no publish circuit breakers configured');
});

test('all breakers closed passes, even with lifetime rejections on the row', () => {
  const report = diagnoseBusHealth(
    baseInput({
      circuitBreakers: [
        breaker({ rejectedMessages: 7 }),
        breaker({ topic: 'billing', rejectedMessages: 3 }),
      ],
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'circuit-breakers');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, '2 publish circuit breaker(s), all closed');
});

test('a half-open breaker warns and degrades the overall report', () => {
  const report = diagnoseBusHealth(
    baseInput({
      circuitBreakers: [breaker({ state: 'half-open', rejectedMessages: 4 })],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'circuit-breakers');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /half-open \(probing the downstream\)/);
  assert.match(result.detail, /topic "orders": state half-open, 4 rejected message\(s\)/);
  assert.match(result.suggestion, /revisePublishCircuitBreaker/);
  assert.match(result.suggestion, /getStats\(\)\.circuitBreakers/);
  for (const c of report.checks) {
    if (c.name !== 'circuit-breakers') assert.equal(c.status, 'pass', c.name);
  }
});

test('an open breaker fails and makes the overall report critical', () => {
  const report = diagnoseBusHealth(
    baseInput({
      circuitBreakers: [breaker({ state: 'open', rejectedMessages: 12 })],
    }),
  );
  assert.equal(report.status, 'critical');
  const result = check(report, 'circuit-breakers');
  assert.equal(result.status, 'fail');
  assert.match(result.detail, /open \(publishes are being fast-fail refused\)/);
  assert.match(result.detail, /topic "orders": state open, 12 rejected message\(s\)/);
  assert.match(result.suggestion, /downstream/);
});

test('mixed states take the worst grade and list every offending row', () => {
  const report = diagnoseBusHealth(
    baseInput({
      circuitBreakers: [
        breaker({ topic: 'orders', state: 'half-open', rejectedMessages: 1 }),
        breaker({ topic: 'billing', state: 'closed', rejectedMessages: 9 }),
        breaker({ topic: 'shipping', state: 'open', rejectedMessages: 5 }),
      ],
    }),
  );
  assert.equal(report.status, 'critical');
  const result = check(report, 'circuit-breakers');
  assert.equal(result.status, 'fail');
  assert.match(result.detail, /topic "shipping": state open, 5 rejected message\(s\)/);
  assert.match(result.detail, /topic "orders": state half-open, 1 rejected message\(s\)/);
  // The closed row is not listed as an offender.
  assert.doesNotMatch(result.detail, /billing/);
});

test('bus integration: a really tripped breaker fails exportBusHealth', async () => {
  const bus = new EventBus();
  bus.subscribe(
    'orders',
    () => {
      throw new Error('boom');
    },
    { healthProbe: { maxConsecutiveFailures: 3 } },
  );
  bus.publish('orders', 'a');
  bus.publish('orders', 'b');
  bus.publish('orders', 'c');
  await flush();
  bus.setPublishCircuitBreaker('orders', { consecutiveShedPublishes: 1 });
  bus.publish('orders', 'd'); // trips open immediately
  assert.equal(bus.circuitBreakerState('orders'), 'open');
  assert.throws(() => bus.publish('orders', 'refused'));
  const report = bus.exportBusHealth();
  const result = check(report, 'circuit-breakers');
  assert.equal(result.status, 'fail');
  assert.match(result.detail, /topic "orders": state open, 1 rejected message\(s\)/);
  assert.equal(report.status, 'critical');
});
