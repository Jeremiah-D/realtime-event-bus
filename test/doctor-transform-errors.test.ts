/**
 * Doctor `transform-errors` check (EB-658): a throwing publish-side
 * transform middleware (`setTopicTransforms`, EB-147) is counted in
 * `getStats().transformErrors` / `TopicStats.transformErrors` and
 * rethrown, so the publish fails fast — but that counter never
 * reached the doctor, so a transform throwing on every matching
 * publish silently refused all traffic on its topic while
 * `exportBusHealth()` reported healthy. Cumulative warn family
 * (EB-646/649/651/652/656): any total above zero warns, never
 * auto-clears, no threshold, never fails. Detail carries total and
 * per-topic counts only — never payloads, error objects, or
 * transform functions. Read-only: transform execution and rethrow
 * semantics are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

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

test('an old snapshot without the field passes (absent means pre-EB-658)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'transform-errors');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no transform middleware errors: no counters in this snapshot (it predates EB-658; live stats always carry them, zero when no setTopicTransforms chain has thrown)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero errors passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ transformErrors: { total: 0, byTopic: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'transform-errors');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no transform middleware errors: 0 publish(es) refused by a throwing setTopicTransforms chain since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative errors warn degraded with exact detail, byTopic worst first', () => {
  const report = diagnoseBusHealth(
    baseInput({
      transformErrors: {
        total: 9,
        byTopic: [
          { topic: 'orders.created', failures: 2 },
          { topic: 'payments.settled', failures: 7 },
          { topic: 'idle.topic', failures: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'transform-errors');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'transform middleware errors since start: 9 publish(es) refused fail-fast by a throwing setTopicTransforms chain — the error is rethrown to the publisher with zero side effects, so matching publishes never reached subscribers: topic "payments.settled": 7 failure(s); topic "orders.created": 2 failure(s)',
  );
  assert.equal(
    result.suggestion,
    'inspect the setTopicTransforms middleware registered for the listed topics and fix the throwing transform — the counter is cumulative and does not auto-clear — and compare getStats().transformErrors',
  );
  for (const c of report.checks) {
    if (c.name !== 'transform-errors') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single error already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(
    baseInput({ transformErrors: { total: 1, byTopic: [{ topic: 't', failures: 1 }] } }),
  );
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'transform-errors').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({
      transformErrors: { total: 1_000_000, byTopic: [{ topic: 't', failures: 1_000_000 }] },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'transform-errors').status, 'warn');
});

test('the check sits after authz-denied in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 26);
  assert.equal(names.indexOf('transform-errors'), names.indexOf('authz-denied') + 1);
  assert.equal(names.indexOf('outbox-relay-lag'), names.indexOf('transform-errors') + 1);
});

test('bus integration: a throwing transform counts into the doctor, counts only', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('orders.**', (msg) => received.push(msg.payload));
    bus.setTopicTransforms('orders.**', [
      () => {
        throw new Error('secret-transform-boom');
      },
    ]);
    assert.equal(bus.getStats().transformErrors, 0);
    assert.equal(check(bus.exportBusHealth(), 'transform-errors').status, 'pass');

    assert.throws(
      () => bus.publish('orders.created', { token: 'hunter2-payload' }),
      /secret-transform-boom/,
    );
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(received, []);
    assert.equal(bus.getStats().transformErrors, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'transform-errors');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^transform middleware errors since start: 1 /);
    assert.ok(result.detail.includes('topic "orders.created": 1 failure(s)'));
    // Counts and topic names only: no payload or error text leaks.
    for (const leak of ['hunter2-payload', 'secret-transform-boom']) {
      assert.ok(!result.detail.includes(leak), `detail must not contain ${leak}`);
      assert.ok(!result.suggestion.includes(leak), `suggestion must not contain ${leak}`);
    }
    assert.match(result.suggestion, /setTopicTransforms/);
    assert.match(result.suggestion, /getStats\(\)\.transformErrors$/);
  } finally {
    await bus.close();
  }
});

test('bus integration: errors on multiple topics list separate rows', async () => {
  const bus = new EventBus();
  try {
    bus.setTopicTransforms('a.**', [
      () => {
        throw new Error('a boom');
      },
    ]);
    bus.setTopicTransforms('b.**', [
      () => {
        throw new Error('b boom');
      },
    ]);
    assert.throws(() => bus.publish('a.one', {}), /a boom/);
    assert.throws(() => bus.publish('b.two', {}), /b boom/);
    assert.throws(() => bus.publish('b.two', {}), /b boom/);
    assert.equal(bus.getStats().transformErrors, 3);
    const result = check(bus.exportBusHealth(), 'transform-errors');
    assert.equal(result.status, 'warn');
    assert.ok(result.detail.includes('topic "b.two": 2 failure(s)'));
    assert.ok(result.detail.includes('topic "a.one": 1 failure(s)'));
    assert.ok(
      result.detail.indexOf('b.two') < result.detail.indexOf('a.one'),
      'worst topic first',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: a successful transform does not trigger the check', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('orders.**', (msg) => received.push(msg.payload));
    bus.setTopicTransforms('orders.**', [
      (p) => ({ ...(p as Record<string, unknown>), normalized: true }),
    ]);
    assert.equal(bus.publish('orders.created', { id: 1 }), 1);
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(received, [{ id: 1, normalized: true }]);
    assert.equal(bus.getStats().transformErrors, 0);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'healthy');
    assert.equal(
      check(report, 'transform-errors').detail,
      'no transform middleware errors: 0 publish(es) refused by a throwing setTopicTransforms chain since start',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: the warn is cumulative and never auto-clears', async () => {
  const bus = new EventBus();
  try {
    bus.setTopicTransforms('t', [
      () => {
        throw new Error('boom');
      },
    ]);
    assert.throws(() => bus.publish('t', { a: 1 }), /boom/);
    assert.equal(check(bus.exportBusHealth(), 'transform-errors').status, 'warn');

    // Removing the broken chain lets traffic flow again, but the
    // cumulative counter — and the warn — stay.
    bus.clearTopicTransforms('t');
    const received: unknown[] = [];
    bus.subscribe('t', (msg) => received.push(msg.payload));
    assert.equal(bus.publish('t', { a: 2 }), 1);
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(received, [{ a: 2 }]);
    assert.equal(bus.getStats().transformErrors, 1);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    assert.equal(check(report, 'transform-errors').status, 'warn');
  } finally {
    await bus.close();
  }
});
