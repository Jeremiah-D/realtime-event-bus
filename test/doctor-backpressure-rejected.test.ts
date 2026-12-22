/**
 * Doctor `backpressure-rejected` check (EB-683): `tryPublish`
 * sheds a publish before admission when a matched subscriber's
 * live queue sits at or above its high-water mark (EB-193), and
 * each shed increments the cumulative counter
 * (`getStats().backpressureRejected`). The producer is told
 * synchronously and can back off, so the shed is signalled, not
 * silent — but a nonzero total proves a slow consumer forced
 * publish-side shedding, and no other check grades that, so
 * once the queue drained `exportBusHealth()` reported healthy
 * again with no trace producers were turned away. Cumulative
 * warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682):
 * any total above zero warns, never auto-clears, no threshold,
 * never fails. Read-only: `tryPublish` semantics and per-topic
 * `TopicStats.backpressureRejected` rows are unchanged.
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

test('an old snapshot without the field passes (absent means pre-EB-683)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'backpressure-rejected');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no backpressure rejections: no counters in this snapshot (it predates EB-683; live stats always carry them, zero when no tryPublish has been shed)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero rejections pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ backpressureRejected: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'backpressure-rejected');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no backpressure rejections: 0 tryPublish calls shed since start because a matched subscriber queue sat at or above its high-water mark',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative rejections warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ backpressureRejected: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'backpressure-rejected');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'backpressure rejections since start: 3 tryPublish calls shed because a matched subscriber queue sat at or above its high-water mark — the producer was told synchronously and could back off, but a slow consumer forced publish-side shedding and the counter does not auto-clear when the queue drains',
  );
  assert.equal(
    result.suggestion,
    'find the slow subscriber behind the high-water mark (its handler speed, queueSize, or highWaterMarkRatio) and check producers retry shed publishes instead of dropping them; the counter is cumulative and does not auto-clear — and compare getStats().backpressureRejected',
  );
  for (const c of report.checks) {
    if (c.name !== 'backpressure-rejected') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single rejection already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ backpressureRejected: { total: 1 } }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'backpressure-rejected').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ backpressureRejected: { total: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'backpressure-rejected').status, 'warn');
});

test('coexists with dedup-dropped without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      backpressureRejected: { total: 2 },
      dedupDropped: { total: 5 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'backpressure-rejected').status, 'warn');
  assert.equal(check(report, 'dedup-dropped').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({ backpressureRejected: { total: 0 }, dedupDropped: { total: 0 } }),
  );
  assert.equal(check(clean, 'backpressure-rejected').status, 'pass');
  assert.equal(check(clean, 'dedup-dropped').status, 'pass');
});

test('the check sits after dedup-dropped in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 40);
  assert.equal(
    names.indexOf('backpressure-rejected'),
    names.indexOf('dedup-dropped') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('delayed-capacity-rejected') + 1,
  );
});

test('bus integration: a real shed warns, matches getStats, count only, and does not auto-clear', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (m) => received.push(m.payload), {
      queueSize: 10,
      highWaterMarkRatio: 0.5,
    });
    assert.equal(check(bus.exportBusHealth(), 'backpressure-rejected').status, 'pass');
    // Synchronous publishes pile backlog (the flush runs on a
    // microtask): 5 queued = exactly the high-water mark.
    for (let i = 0; i < 5; i++) assert.equal(bus.publish('t', i), 1);
    const shed = bus.tryPublish('t', 'hunter2-payload');
    assert.deepEqual(shed, { admitted: false, reason: 'backpressure', accepted: 0 });
    assert.equal(bus.getStats().backpressureRejected, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'backpressure-rejected');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^backpressure rejections since start: 1 /);
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.backpressureRejected$/);

    // The queue drains and the shed payload never arrives, but
    // the cumulative counter keeps warning: no auto-clear.
    await flush();
    assert.equal(received.length, 5);
    assert.ok(!received.includes('hunter2-payload'));
    const after = check(bus.exportBusHealth(), 'backpressure-rejected');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /^backpressure rejections since start: 1 /);
  } finally {
    await bus.close();
  }
});

test('bus integration: admitted tryPublish on a healthy queue never warns', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (m) => received.push(m.payload), {
      queueSize: 10,
      highWaterMarkRatio: 0.5,
    });
    const admitted = bus.tryPublish('t', 'hello');
    assert.equal(admitted.admitted, true);
    await flush();
    assert.deepEqual(received, ['hello']);
    assert.equal(bus.getStats().backpressureRejected, 0);
    const result = check(bus.exportBusHealth(), 'backpressure-rejected');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no backpressure rejections: 0 tryPublish calls shed since start because a matched subscriber queue sat at or above its high-water mark',
    );
  } finally {
    await bus.close();
  }
});
