/**
 * Doctor `project-errors` check (EB-662): a throwing delivery-side
 * projection middleware (`SubscribeOptions.project`, EB-144) is
 * counted in `getStats().projectErrors` /
 * `ProjectionStat.projectErrors` and rides the same failure path as a
 * throwing handler — but that counter never reached the doctor, so a
 * projection throwing on every delivery starved its subscriber of
 * usable payloads while `exportBusHealth()` reported healthy, the
 * delivery-side twin of the publish-side gap EB-658 closed.
 * Cumulative warn family (EB-646/649/651/652/656/658): any total
 * above zero warns, never auto-clears, no threshold, never fails.
 * Detail carries total and per-subscriber counts only — never
 * payloads, error objects, or project functions. Read-only:
 * projection evaluation and redelivery/DLQ-nack semantics unchanged.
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

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

test('an old snapshot without the field passes (absent means pre-EB-662)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'project-errors');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no projection middleware errors: no counters in this snapshot (it predates EB-662; live stats always carry them, zero when no SubscribeOptions.project function has thrown)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero errors passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ projectErrors: { total: 0, bySubscriber: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'project-errors');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no projection middleware errors: 0 deliverie(s) failed in a throwing SubscribeOptions.project function since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative errors warn degraded with exact detail, bySubscriber worst first', () => {
  const report = diagnoseBusHealth(
    baseInput({
      projectErrors: {
        total: 9,
        bySubscriber: [
          { subscriberId: 'sub-a', pattern: 'orders.**', failures: 2 },
          { subscriberId: 'sub-b', pattern: 'payments.**', failures: 7 },
          { subscriberId: 'sub-idle', pattern: 'idle.**', failures: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'project-errors');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'projection middleware errors since start: 9 deliverie(s) failed in a throwing SubscribeOptions.project function — the throw rides the same failure path as a throwing handler, so the affected subscribers never received a usable payload: subscriber "sub-b" (pattern "payments.**"): 7 failure(s); subscriber "sub-a" (pattern "orders.**"): 2 failure(s)',
  );
  assert.equal(
    result.suggestion,
    'inspect the SubscribeOptions.project function registered for the listed subscribers and fix the throwing projection — the counter is cumulative and does not auto-clear — and compare getStats().projectErrors',
  );
  for (const c of report.checks) {
    if (c.name !== 'project-errors') assert.equal(c.status, 'pass', c.name);
  }
});

test('detail truncates to the worst five subscribers', () => {
  const bySubscriber = Array.from({ length: 7 }, (_, i) => ({
    subscriberId: `sub-${i}`,
    pattern: `t${i}.**`,
    failures: i + 1,
  }));
  const report = diagnoseBusHealth(
    baseInput({ projectErrors: { total: 28, bySubscriber } }),
  );
  const result = check(report, 'project-errors');
  assert.equal(result.status, 'warn');
  assert.ok(result.detail.includes('(showing 5 of 7 subscriber(s))'));
  assert.ok(result.detail.includes('subscriber "sub-6" (pattern "t6.**"): 7 failure(s)'));
  assert.ok(result.detail.includes('subscriber "sub-2" (pattern "t2.**"): 3 failure(s)'));
  assert.ok(!result.detail.includes('sub-1'));
  assert.ok(!result.detail.includes('sub-0'));
});

test('a single error already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(
    baseInput({
      projectErrors: {
        total: 1,
        bySubscriber: [{ subscriberId: 's', pattern: 't', failures: 1 }],
      },
    }),
  );
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'project-errors').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({
      projectErrors: {
        total: 1_000_000,
        bySubscriber: [{ subscriberId: 's', pattern: 't', failures: 1_000_000 }],
      },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'project-errors').status, 'warn');
});

test('the check sits after transform-errors in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 55);
  assert.equal(names.indexOf('project-errors'), names.indexOf('transform-errors') + 1);
  assert.equal(names.indexOf('lineage-cycle-rejections'), names.indexOf('project-errors') + 1);
});

test('bus integration: a throwing projection counts into the doctor, counts only', async () => {
  const bus = new EventBus();
  try {
    let attempts = 0;
    const sub = bus.subscribeReliable(
      'orders.**',
      (delivery) => {
        attempts += 1;
        delivery.ack();
      },
      {
        project: () => {
          throw new Error('secret-projection-boom');
        },
        deadLetter: { maxRedeliveries: 0 },
      },
    );
    assert.equal(bus.getStats().projectErrors, 0);
    assert.equal(check(bus.exportBusHealth(), 'project-errors').status, 'pass');

    bus.publish('orders.created', { token: 'hunter2-payload' });
    await flush();
    await flush();
    assert.equal(attempts, 0);
    assert.equal(bus.getStats().projectErrors, 1);
    const row = bus.getStats().projections.find((p) => p.subscriberId === sub.id);
    assert.ok(row !== undefined);
    assert.equal(row.projectErrors, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'project-errors');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^projection middleware errors since start: 1 /);
    assert.ok(
      result.detail.includes(
        `subscriber "${sub.id}" (pattern "orders.**"): 1 failure(s)`,
      ),
    );
    // Counts, ids, and patterns only: no payload or error text leaks.
    for (const leak of ['hunter2-payload', 'secret-projection-boom']) {
      assert.ok(!result.detail.includes(leak), `detail must not contain ${leak}`);
      assert.ok(!result.suggestion.includes(leak), `suggestion must not contain ${leak}`);
    }
    assert.match(result.suggestion, /SubscribeOptions\.project/);
    assert.match(result.suggestion, /getStats\(\)\.projectErrors$/);
  } finally {
    await bus.close();
  }
});

test('bus integration: errors on multiple subscribers list separate rows, worst first', async () => {
  const bus = new EventBus();
  try {
    const mk = (pattern: string) =>
      bus.subscribeReliable(pattern, (delivery) => delivery.ack(), {
        project: () => {
          throw new Error('cannot project');
        },
        deadLetter: { maxRedeliveries: 0 },
      });
    const a = mk('a.**');
    const b = mk('b.**');
    bus.publish('a.one', {});
    bus.publish('b.two', {});
    bus.publish('b.two', {});
    await flush();
    await flush();
    assert.equal(bus.getStats().projectErrors, 3);
    const result = check(bus.exportBusHealth(), 'project-errors');
    assert.equal(result.status, 'warn');
    assert.ok(result.detail.includes(`subscriber "${b.id}" (pattern "b.**"): 2 failure(s)`));
    assert.ok(result.detail.includes(`subscriber "${a.id}" (pattern "a.**"): 1 failure(s)`));
    assert.ok(
      result.detail.indexOf(b.id) < result.detail.indexOf(a.id),
      'worst subscriber first',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: a successful projection does not trigger the check', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('orders.**', (msg) => received.push(msg.payload), {
      project: (payload) => ({ ...(payload as Record<string, unknown>), masked: true }),
    });
    assert.equal(bus.publish('orders.created', { id: 1 }), 1);
    await flush();
    assert.deepEqual(received, [{ id: 1, masked: true }]);
    assert.equal(bus.getStats().projectErrors, 0);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'healthy');
    assert.equal(
      check(report, 'project-errors').detail,
      'no projection middleware errors: 0 deliverie(s) failed in a throwing SubscribeOptions.project function since start',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: warn is cumulative; unsubscribed projector leaves total, no rows', async () => {
  const bus = new EventBus();
  try {
    const sub = bus.subscribeReliable('t', (delivery) => delivery.ack(), {
      project: () => {
        throw new Error('boom');
      },
      deadLetter: { maxRedeliveries: 0 },
    });
    bus.publish('t', { a: 1 });
    await flush();
    await flush();
    assert.equal(check(bus.exportBusHealth(), 'project-errors').status, 'warn');

    // Unsubscribing removes the per-subscriber row, but the cumulative
    // total — and the warn — stay, with no subscriber list to show.
    sub.unsubscribe();
    assert.equal(bus.getStats().projectErrors, 1);
    assert.deepEqual(bus.getStats().projections, []);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'project-errors');
    assert.equal(result.status, 'warn');
    assert.equal(
      result.detail,
      'projection middleware errors since start: 1 deliverie(s) failed in a throwing SubscribeOptions.project function — the throw rides the same failure path as a throwing handler, so the affected subscribers never received a usable payload',
    );
  } finally {
    await bus.close();
  }
});
