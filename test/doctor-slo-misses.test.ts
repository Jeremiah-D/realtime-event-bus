/**
 * Doctor `slo-misses` check (EB-705): the processing-latency
 * SLO (per-subscriber `latencySlo.p99ThresholdMs` over the
 * windowed handler p99, EB-53) counts edge-triggered miss
 * excursions in the cumulative `getStats().sloMisses` while
 * `processingLatencySloAlert` attribution is armed (EB-133),
 * but no check graded it and `metrics.ts` has no series for
 * it: `slow-subscribers` only grades the current p99 window,
 * so once p99 fell back and the alerted latch rearmed, a
 * fired miss left no live signal and `exportBusHealth()`
 * reported healthy. Excursion-level count only: not a count
 * of over-threshold messages, not the current p99, and
 * `slow-subscribers` grades the current breach separately, so
 * the two never double-count. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700/701/702/703/704):
 * a total above zero warns, never auto-clears, no threshold,
 * never fails. Count only: subscriber ids, patterns, and
 * payloads never enter the report, and the live
 * `sloMissesByPhase` rows are suggestion evidence, not graded
 * themselves. Read-only: p99 window, alerted latch, and
 * phase-attribution semantics are unchanged, and no
 * Prometheus series is added.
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

/** Yields until the bus's scheduled flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

test('an old snapshot without the field passes (absent means pre-EB-705)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'slo-misses');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no SLO misses: no counters in this snapshot (it predates EB-705; live stats always carry them, zero when processing-latency SLO attribution was never armed or no excursion ever fired)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ sloMisses: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'slo-misses');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no SLO misses: 0 processing-latency SLO miss excursion(s) since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative miss excursions warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ sloMisses: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'slo-misses');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    "SLO misses since start: 3 processing-latency SLO miss excursion(s) fired — each is one edge-triggered excursion (a latency-SLO subscriber's windowed handler p99 crossed its latencySlo.p99ThresholdMs for a subscriber created while processingLatencySloAlert attribution was armed), not a count of over-threshold messages and not the current p99; slow-subscribers grades current p99 breaches separately, so the two do not double-count, and the counter does not auto-clear when p99 falls back and the latch rearms",
  );
  assert.equal(
    result.suggestion,
    'inspect the slow handlers behind the misses and check whether their latencySlo p99 thresholds still match handler speed, tuning the per-subscriber latencySlo options or the attribution arming via setProcessingLatencySloAlert if the misses are unintended; compare getStats().sloMissesByPhase for per-subscriber phase attribution (queue wait vs handler time) and getStats().sloMisses over time — excursions are only counted for subscribers created while processingLatencySloAlert attribution is armed (setProcessingLatencySloAlert governs new subscriptions; already-armed subscribers keep counting), so a zero total may mean attribution was never armed for them and their misses go uncounted; the counter is cumulative and does not auto-clear',
  );
  for (const c of report.checks) {
    if (c.name !== 'slo-misses') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single excursion already warns; huge counts still only warn, never fail', () => {
  const single = diagnoseBusHealth(baseInput({ sloMisses: { total: 1 } }));
  assert.equal(check(single, 'slo-misses').status, 'warn');
  const huge = diagnoseBusHealth(baseInput({ sloMisses: { total: 1_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'slo-misses').status, 'warn');
});

test('coexists with slow-subscribers without double-counting', () => {
  const breaching = [
    {
      subscriberId: 'sub-1',
      pattern: 'orders',
      p99Ms: 50,
      thresholdMs: 10,
    },
  ];
  const report = diagnoseBusHealth(
    baseInput({ sloMisses: { total: 2 }, breachingSubscribers: breaching }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'slo-misses').status, 'warn');
  assert.equal(check(report, 'slow-subscribers').status, 'warn');
  // p99 back within threshold: the current-window check passes
  // while the cumulative excursion count keeps warning.
  const recovered = diagnoseBusHealth(
    baseInput({ sloMisses: { total: 2 }, breachingSubscribers: [] }),
  );
  assert.equal(check(recovered, 'slow-subscribers').status, 'pass');
  assert.equal(check(recovered, 'slo-misses').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({ sloMisses: { total: 0 }, breachingSubscribers: [] }),
  );
  assert.equal(check(clean, 'slo-misses').status, 'pass');
  assert.equal(check(clean, 'slow-subscribers').status, 'pass');
});

test('the check sits after lag-slo-breaches in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 63);
  assert.equal(
    names.indexOf('slo-misses'),
    names.indexOf('lag-slo-breaches') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('slo-misses') + 5,
  );
});

test('bus integration: a real miss warns, matches getStats, count only, and survives p99 recovery and disarming', async () => {
  // Excursions are only counted while attribution is armed;
  // disarming afterwards must not clear the cumulative count
  // or the warning.
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now, processingLatencySloAlert: true });
  let slow = true;
  try {
    bus.subscribe(
      'orders-secret-pattern',
      () => {
        if (slow) clock.nowMs += 50; // 50ms of handler work
      },
      {
        latencySlo: {
          windowSize: 10,
          p99ThresholdMs: 10,
          onLatencySloMiss: () => {},
        },
      },
    );
    const before = check(bus.exportBusHealth(), 'slo-misses');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 processing-latency SLO miss excursion\(s\)/);

    bus.publish('orders-secret-pattern', 'hunter2-payload');
    await flush();
    assert.equal(bus.getStats().sloMisses, 1);
    assert.equal(bus.getStats().sloMissesByPhase.length, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'slo-misses');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^SLO misses since start: 1 processing-latency /);
    assert.match(result.detail, /not a count of over-threshold messages/);
    assert.match(result.detail, /slow-subscribers grades current p99/);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.ok(!result.detail.includes('orders-secret-pattern'));
    assert.ok(!result.suggestion.includes('orders-secret-pattern'));
    assert.match(result.suggestion, /setProcessingLatencySloAlert/);
    assert.match(result.suggestion, /getStats\(\)\.sloMissesByPhase/);
    // The current p99 breach is graded separately, live.
    assert.equal(check(report, 'slow-subscribers').status, 'warn');

    // Fast handlers refill the window: p99 falls back, the
    // latch rearms, and slow-subscribers passes again — the
    // cumulative excursion count (and the warning) stays.
    slow = false;
    for (let i = 0; i < 20; i += 1) bus.publish('orders-secret-pattern', i);
    await flush();
    assert.equal(bus.getStats().sloMisses, 1);
    assert.equal(check(bus.exportBusHealth(), 'slow-subscribers').status, 'pass');
    const after = check(bus.exportBusHealth(), 'slo-misses');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 1 processing-latency/);

    // Disarming attribution governs only new subscriptions
    // (EB-331): this already-armed subscriber keeps counting,
    // so a second excursion takes the cumulative total to 2
    // and the warning stays.
    bus.setProcessingLatencySloAlert(false);
    slow = true;
    bus.publish('orders-secret-pattern', 'hunter2-again');
    await flush();
    assert.equal(bus.getStats().sloMisses, 2);
    const disarmed = check(bus.exportBusHealth(), 'slo-misses');
    assert.equal(disarmed.status, 'warn');
    assert.match(disarmed.detail, /since start: 2 processing-latency/);
  } finally {
    await bus.close();
  }
});

test('bus integration: attribution never armed passes as zero even when the SLO fires', async () => {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const events: unknown[] = [];
  // No processingLatencySloAlert: the miss callback still
  // fires (EB-53), but no excursion is counted (EB-133).
  const bus = new EventBus({ now: clock.now });
  try {
    bus.subscribe(
      'orders',
      () => {
        clock.nowMs += 50;
      },
      {
        latencySlo: {
          windowSize: 10,
          p99ThresholdMs: 10,
          onLatencySloMiss: (e) => events.push(e),
        },
      },
    );
    bus.publish('orders', 'a');
    await flush();
    assert.equal(events.length, 1);
    assert.equal(bus.getStats().sloMisses, 0);
    const result = check(bus.exportBusHealth(), 'slo-misses');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no SLO misses: 0 processing-latency SLO miss excursion(s) since start',
    );
  } finally {
    await bus.close();
  }
  const plain = new EventBus();
  try {
    assert.equal(plain.getStats().sloMisses, 0);
    assert.equal(check(plain.exportBusHealth(), 'slo-misses').status, 'pass');
  } finally {
    await plain.close();
  }
});
