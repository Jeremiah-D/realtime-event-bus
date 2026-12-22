/**
 * Doctor `pressure-shed` check (EB-679): a publish that would push
 * the bus-wide pending backlog past the fan-out pressure budget
 * (`EventBusOptions.maxPendingMessages`, EB-156) is shed whole at
 * admission and its matched subscribers never see it. The
 * cumulative counter (`getStats().pendingPressure`) never reached
 * the doctor: `subscriber-lag` and `slow-subscribers` grade only
 * the live backlog, so once it drains `exportBusHealth()` reported
 * healthy again and the deliberate load-shedding left no trace.
 * Cumulative warn family (EB-646/649/651/652/656/658/662/665/668/
 * 672/675/677): any total above zero warns, never auto-clears, no
 * threshold, never fails. No per-topic rows exist for this
 * counter, so the detail carries the count only — never payloads.
 * Read-only: the budget and shed policy are unchanged.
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

test('an old snapshot without the field passes (absent means pre-EB-679)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'pressure-shed');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no publish pressure sheds: no counters in this snapshot (it predates EB-679; live stats always carry them, zero when no publish has been shed by the fan-out pressure budget)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero sheds pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ pressureShed: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'pressure-shed');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no publish pressure sheds: 0 publish(es) shed by the bus-wide fan-out pressure budget (maxPendingMessages) since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative sheds warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ pressureShed: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'pressure-shed');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'publish pressure sheds since start: 3 publish(es) shed by the bus-wide fan-out pressure budget (maxPendingMessages) — matched subscribers never saw them, and draining the pending backlog does not clear this counter',
  );
  assert.equal(
    result.suggestion,
    'inspect the slowest subscribers for the backlog that filled the pending budget, scale consumers or raise maxPendingMessages if the sheds are unintended; the counter is cumulative and does not auto-clear — and compare getStats().pendingPressure',
  );
  for (const c of report.checks) {
    if (c.name !== 'pressure-shed') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single shed already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ pressureShed: { total: 1 } }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'pressure-shed').status, 'warn');
  const huge = diagnoseBusHealth(baseInput({ pressureShed: { total: 1_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'pressure-shed').status, 'warn');
});

test('the check sits after dlq-expired in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 40);
  assert.equal(
    names.indexOf('pressure-shed'),
    names.indexOf('dlq-expired') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('delayed-capacity-rejected') + 1,
  );
});

test('bus integration: real pressure sheds warn and match getStats, count only', async () => {
  const bus = new EventBus({ maxPendingMessages: 5 });
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (m) => {
      received.push(m.payload);
    });
    assert.equal(check(bus.exportBusHealth(), 'pressure-shed').status, 'pass');
    // Synchronous publishes pile backlog (the flush runs on a
    // microtask): the first 5 fit, the rest shed whole.
    for (let i = 0; i < 8; i++) bus.publish('t', { data: 'hunter2-payload' });
    assert.equal(bus.getStats().pendingPressure, 3);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'pressure-shed');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^publish pressure sheds since start: 3 /);
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.pendingPressure$/);
    await flush();
    assert.equal(received.length, 5);
  } finally {
    await bus.close();
  }
});

test('bus integration: without a pressure budget the check never warns', async () => {
  const bus = new EventBus();
  try {
    bus.subscribe('t', () => {});
    for (let i = 0; i < 50; i++) assert.equal(bus.publish('t', i), 1);
    await flush();
    assert.equal(bus.getStats().pendingPressure, 0);
    const result = check(bus.exportBusHealth(), 'pressure-shed');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no publish pressure sheds: 0 publish(es) shed by the bus-wide fan-out pressure budget (maxPendingMessages) since start',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: draining the backlog does not clear the warn', async () => {
  const bus = new EventBus({ maxPendingMessages: 2 });
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (m) => {
      received.push(m.payload);
    });
    for (let i = 0; i < 4; i++) bus.publish('t', i);
    assert.equal(bus.getStats().pendingPressure, 2);
    await flush();
    assert.deepEqual(received, [0, 1]);
    // The backlog is empty and fresh publishes are admitted again —
    // the cumulative warn must not clear.
    assert.equal(bus.publish('t', 'again'), 1);
    await flush();
    assert.deepEqual(received, [0, 1, 'again']);
    const report = bus.exportBusHealth();
    const result = check(report, 'pressure-shed');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^publish pressure sheds since start: 2 /);
    assert.equal(report.status, 'degraded');
  } finally {
    await bus.close();
  }
});
