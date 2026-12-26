/**
 * Doctor `causal-regressed-messages` check (EB-698): a causal
 * subscriber's gate delivers a message immediately when its
 * clock is below the source's expectation (a duplicate, or a
 * late arrival from before the horizon), counted in the
 * cumulative `getStats().causalBuffer.regressedMessages`, but
 * no check graded it: a producer whose Lamport clock goes
 * backwards, or a replay source re-feeding old messages,
 * silently bypassed the happens-before wait while
 * `exportBusHealth()` reported healthy. Cumulative warn
 * family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697):
 * a total above zero warns, never auto-clears, no threshold,
 * never fails. The message is delivered, not lost — only the
 * ordering guarantee was given up. Count only: source names,
 * subscriber ids, and payloads never enter the report.
 * Read-only: regression delivery and expectation semantics
 * are unchanged, and `causalBuffer.depth` is not graded.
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

test('an old snapshot without the field passes (absent means pre-EB-698)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'causal-regressed-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no causal-regressed messages: no counters in this snapshot (it predates EB-698; live stats always carry them, zero when no causal message has been delivered immediately on clock regression)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ causalRegressedMessages: { total: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'causal-regressed-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no causal-regressed messages: 0 message(s) delivered immediately on causal clock regression since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative regressions warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ causalRegressedMessages: { total: 3 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'causal-regressed-messages');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'causal-regressed messages since start: 3 message(s) delivered immediately because their causal clock was below the source expectation (a duplicate or a late arrival from before the horizon) — the messages were delivered, not lost, but the happens-before wait was bypassed and the expectation was not moved backwards, and the counter does not auto-clear',
  );
  assert.equal(
    result.suggestion,
    'check producer Lamport-clock monotonicity and look for duplicate or late replays from before the subscriber horizon; the counter is cumulative and does not auto-clear — and compare getStats().causalBuffer.regressedMessages',
  );
  for (const c of report.checks) {
    if (c.name !== 'causal-regressed-messages') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single regression already warns; huge counts still only warn', () => {
  const single = diagnoseBusHealth(
    baseInput({ causalRegressedMessages: { total: 1 } }),
  );
  assert.equal(check(single, 'causal-regressed-messages').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ causalRegressedMessages: { total: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'causal-regressed-messages').status, 'warn');
});

test('coexists with causal-buffer-dropped without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      causalRegressedMessages: { total: 1 },
      causalBufferDropped: { total: 2, depth: 0 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'causal-regressed-messages').status, 'warn');
  assert.equal(check(report, 'causal-buffer-dropped').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      causalRegressedMessages: { total: 0 },
      causalBufferDropped: { total: 0, depth: 5 },
    }),
  );
  assert.equal(check(clean, 'causal-regressed-messages').status, 'pass');
  assert.equal(check(clean, 'causal-buffer-dropped').status, 'pass');
});

test('the check sits after ttl-expired-messages in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 63);
  assert.equal(
    names.indexOf('causal-regressed-messages'),
    names.indexOf('ttl-expired-messages') + 1,
  );
  assert.equal(
    names.indexOf('barrier-dropped'),
    names.indexOf('causal-regressed-messages') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('causal-regressed-messages') + 12,
  );
});

test('bus integration: a real clock regression warns, matches getStats, count only, and does not auto-clear', async () => {
  const bus = new EventBus();
  try {
    const received: string[] = [];
    bus.subscribe('hunter2-orders', (m) => received.push(m.payload as string), {
      causal: true,
    });
    const before = check(bus.exportBusHealth(), 'causal-regressed-messages');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 message\(s\)/);

    bus.publish('hunter2-orders', 'c0', {
      causal: { source: 'hunter2-source', clock: 0 },
    });
    bus.publish('hunter2-orders', 'c1', {
      causal: { source: 'hunter2-source', clock: 1 },
    });
    await flush();
    assert.deepEqual(received, ['c0', 'c1']);
    assert.equal(bus.getStats().causalBuffer.regressedMessages, 0);

    // Duplicate from before the horizon: delivered at once,
    // expectation stays at 2.
    bus.publish('hunter2-orders', 'hunter2-payload', {
      causal: { source: 'hunter2-source', clock: 0 },
    });
    await flush();
    assert.deepEqual(received, ['c0', 'c1', 'hunter2-payload']);
    assert.equal(bus.getStats().causalBuffer.regressedMessages, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'causal-regressed-messages');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^causal-regressed messages since start: 1 message\(s\) /);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.match(result.suggestion, /Lamport-clock monotonicity/);
    assert.match(result.suggestion, /regressedMessages/);

    // The stream continuing cleanly does not clear the counter.
    bus.publish('hunter2-orders', 'c2', {
      causal: { source: 'hunter2-source', clock: 2 },
    });
    await flush();
    assert.deepEqual(received, ['c0', 'c1', 'hunter2-payload', 'c2']);
    assert.equal(bus.getStats().causalBuffer.regressedMessages, 1);
    const after = check(bus.exportBusHealth(), 'causal-regressed-messages');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 1 message\(s\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: an in-order causal stream passes as zero', async () => {
  const bus = new EventBus();
  try {
    const received: string[] = [];
    bus.subscribe('orders', (m) => received.push(m.payload as string), {
      causal: true,
    });
    bus.publish('orders', 'c0', { causal: { clock: 0 } });
    bus.publish('orders', 'c1', { causal: { clock: 1 } });
    await flush();
    assert.deepEqual(received, ['c0', 'c1']);
    assert.equal(bus.getStats().causalBuffer.regressedMessages, 0);
    const result = check(bus.exportBusHealth(), 'causal-regressed-messages');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no causal-regressed messages: 0 message(s) delivered immediately on causal clock regression since start',
    );
  } finally {
    await bus.close();
  }
});
