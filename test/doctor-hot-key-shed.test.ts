/**
 * Doctor `hot-key-shed` check (EB-684): when a (subscriber, key)
 * stream's reorder buffer reaches the hotspot threshold with
 * auto-mitigation enabled (EB-115), out-of-order arrivals for
 * that stream are dropped at fan-out instead of piling onto the
 * buffer (their keySeqs marked skipped so the stream never
 * hangs on the gap), and each drop increments the cumulative
 * counter (`getStats().hotKeyShedMessages`). The shed is by
 * design, but those arrivals never reached the subscriber, and
 * no other check graded that, so once the stream recovered
 * `exportBusHealth()` reported healthy again with no trace
 * messages were shed. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683):
 * any total above zero warns, never auto-clears, no threshold,
 * never fails. Read-only: hotspot detection and mitigation
 * thresholds are unchanged, and key names never enter the
 * report.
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

test('an old snapshot without the field passes (absent means pre-EB-684)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'hot-key-shed');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no hot-key shed messages: no counters in this snapshot (it predates EB-684; live stats always carry them, zero when no mitigated stream has shed)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero shed messages pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ hotKeyShed: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'hot-key-shed');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no hot-key shed messages: 0 keyed messages shed since start by hot-key auto-mitigation',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative shed messages warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ hotKeyShed: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'hot-key-shed');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'hot-key shed messages since start: 3 keyed messages dropped at fan-out because their (subscriber, key) stream was under hot-key auto-mitigation — their keySeqs were marked skipped so the stream never hangs on the gap, but those arrivals never reached the subscriber and the counter does not auto-clear when the stream recovers',
  );
  assert.equal(
    result.suggestion,
    'find the mitigated stream behind the shed (getStats().hotKeys, its thresholdDepth/recoverDepth, and why one key piles up out of order) and check whether shed arrivals need replay from elsewhere; the counter is cumulative and does not auto-clear — and compare getStats().hotKeyShedMessages',
  );
  for (const c of report.checks) {
    if (c.name !== 'hot-key-shed') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single shed message already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ hotKeyShed: { total: 1 } }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'hot-key-shed').status, 'warn');
  const huge = diagnoseBusHealth(baseInput({ hotKeyShed: { total: 1_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'hot-key-shed').status, 'warn');
});

test('coexists with backpressure-rejected without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      hotKeyShed: { total: 2 },
      backpressureRejected: { total: 5 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'hot-key-shed').status, 'warn');
  assert.equal(check(report, 'backpressure-rejected').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({ hotKeyShed: { total: 0 }, backpressureRejected: { total: 0 } }),
  );
  assert.equal(check(clean, 'hot-key-shed').status, 'pass');
  assert.equal(check(clean, 'backpressure-rejected').status, 'pass');
});

test('the check sits after backpressure-rejected in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 38);
  assert.equal(
    names.indexOf('hot-key-shed'),
    names.indexOf('backpressure-rejected') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('hot-key-shed') + 1,
  );
});

test('bus integration: a real shed warns, matches getStats, count only, and does not auto-clear', async () => {
  // Determinism as in keyhotspot-auto-mitigate.test.ts: a delayed
  // predecessor holds keySeq 1, so live publishes pile onto the
  // reorder buffer synchronously and engage mitigation.
  const clock = { nowMs: 1_000 };
  const bus = new EventBus({ now: () => clock.nowMs });
  try {
    const received: unknown[] = [];
    bus.subscribe('*', (m) => received.push(m.payload), {
      keyHotspot: { thresholdDepth: 2, autoMitigate: true },
    });
    assert.equal(check(bus.exportBusHealth(), 'hot-key-shed').status, 'pass');
    bus.publishDelayed('a', 'delayed', { delayMs: 10_000, key: 'hunter2-key' });
    bus.publish('b', 'live0', { key: 'hunter2-key' });
    bus.publish('b', 'live1', { key: 'hunter2-key' });
    assert.equal(
      bus.getStats().hotKeys.find((h) => h.key === 'hunter2-key')?.mitigated,
      true,
    );
    bus.publish('b', 'hunter2-payload', { key: 'hunter2-key' });
    assert.equal(bus.getStats().hotKeyShedMessages, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'hot-key-shed');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^hot-key shed messages since start: 1 /);
    assert.ok(!result.detail.includes('hunter2-key'));
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-key'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.hotKeyShedMessages$/);

    // The delayed predecessor fans out and the held buffer drains
    // in order; the shed arrival never lands, but the cumulative
    // counter keeps warning: no auto-clear.
    clock.nowMs += 10_000;
    bus.publish('x', 'trigger');
    await flush();
    assert.ok(received.includes('delayed'));
    assert.ok(received.includes('live0'));
    assert.ok(received.includes('live1'));
    assert.ok(!received.includes('hunter2-payload'));
    const after = check(bus.exportBusHealth(), 'hot-key-shed');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /^hot-key shed messages since start: 1 /);
  } finally {
    await bus.close();
  }
});

test('bus integration: in-order keyed delivery under auto-mitigation never warns', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (m) => received.push(m.payload), {
      keyHotspot: { thresholdDepth: 2, autoMitigate: true },
    });
    bus.publish('t', 'hello', { key: 'k' });
    await flush();
    assert.deepEqual(received, ['hello']);
    assert.equal(bus.getStats().hotKeyShedMessages, 0);
    const result = check(bus.exportBusHealth(), 'hot-key-shed');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no hot-key shed messages: 0 keyed messages shed since start by hot-key auto-mitigation',
    );
  } finally {
    await bus.close();
  }
});
