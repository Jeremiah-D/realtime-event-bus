/**
 * Doctor `delayed-capacity-rejected` check (EB-686): a
 * `publishDelayed` schedule refused by a pending-delayed
 * capacity budget (bus-wide EB-384, per-topic EB-385, per-key
 * EB-389; attributed to the earliest exhausted gate) was never
 * admitted and will not deliver, and each refusal increments
 * one of the three cumulative counters
 * (`getStats().delayedCapacityRejected` /
 * `.topicDelayedCapacityRejected` /
 * `.keyDelayedCapacityRejected`). The budgets are by design,
 * but no other check graded the loss, so once capacity freed
 * up `exportBusHealth()` reported healthy again with no trace
 * schedules were refused. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685):
 * any tier above zero warns, never auto-clears, no threshold,
 * never fails. Read-only: capacity budgets and refusal
 * semantics are unchanged, nothing auto-expands a budget, and
 * topic names, key names, and payloads never enter the report.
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

test('an old snapshot without the field passes (absent means pre-EB-686)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'delayed-capacity-rejected');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no delayed-capacity rejections: no counters in this snapshot (it predates EB-686; live stats always carry them, zero when no delayed schedule has been refused by a capacity budget)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero rejections in every tier pass with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ delayedCapacityRejected: { total: 0, topicTotal: 0, keyTotal: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'delayed-capacity-rejected');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no delayed-capacity rejections: 0 delayed schedules refused by a capacity budget since start (bus-wide 0, per-topic 0, per-key 0)',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative rejections warn degraded with exact per-tier detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ delayedCapacityRejected: { total: 3, topicTotal: 2, keyTotal: 1 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'delayed-capacity-rejected');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'delayed-capacity rejections since start: 6 delayed schedules refused by a capacity budget (bus-wide 3, per-topic 2, per-key 1) — those schedules were never admitted and will not deliver, and the counters do not auto-clear when capacity frees up',
  );
  assert.equal(
    result.suggestion,
    'check the delayed-capacity budgets behind the refusals (getDelayedCapacity() and the per-topic/per-key capacity revisions, pendingDelayed depth, and whether refused schedules need re-publishing from elsewhere); the counters are cumulative and do not auto-clear — and compare getStats().delayedCapacityRejected, getStats().topicDelayedCapacityRejected, and getStats().keyDelayedCapacityRejected',
  );
  for (const c of report.checks) {
    if (c.name !== 'delayed-capacity-rejected') assert.equal(c.status, 'pass', c.name);
  }
});

test('any single tier above zero already warns (no threshold, never fail)', () => {
  for (const tiers of [
    { total: 1, topicTotal: 0, keyTotal: 0 },
    { total: 0, topicTotal: 1, keyTotal: 0 },
    { total: 0, topicTotal: 0, keyTotal: 1 },
    { total: 1_000_000, topicTotal: 0, keyTotal: 0 },
  ]) {
    const report = diagnoseBusHealth(baseInput({ delayedCapacityRejected: tiers }));
    assert.equal(report.status, 'degraded');
    assert.equal(check(report, 'delayed-capacity-rejected').status, 'warn');
  }
});

test('coexists with missed-deadline without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      delayedCapacityRejected: { total: 1, topicTotal: 0, keyTotal: 0 },
      missedDeadline: { total: 2 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'delayed-capacity-rejected').status, 'warn');
  assert.equal(check(report, 'missed-deadline').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      delayedCapacityRejected: { total: 0, topicTotal: 0, keyTotal: 0 },
      missedDeadline: { total: 0 },
    }),
  );
  assert.equal(check(clean, 'delayed-capacity-rejected').status, 'pass');
  assert.equal(check(clean, 'missed-deadline').status, 'pass');
});

test('the check sits after missed-deadline in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 40);
  assert.equal(
    names.indexOf('delayed-capacity-rejected'),
    names.indexOf('missed-deadline') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('delayed-capacity-rejected') + 1,
  );
});

test('bus integration: real refusals in all three tiers warn, match getStats, counts only, and do not auto-clear', async () => {
  const clock = { nowMs: 1_000 };
  const bus = new EventBus({ now: () => clock.nowMs });
  try {
    assert.equal(check(bus.exportBusHealth(), 'delayed-capacity-rejected').status, 'pass');

    // Bus-wide tier (EB-384): a zero budget refuses every schedule.
    bus.setDelayedCapacity(0);
    assert.equal(
      bus.publishDelayed('hunter2-topic', 'hunter2-payload', { delayMs: 1_000 }),
      undefined,
    );
    bus.setDelayedCapacity(undefined);

    // Per-topic tier (EB-385).
    bus.setTopicDelayedCapacity('hunter2-topic', 0);
    assert.equal(
      bus.publishDelayed('hunter2-topic', 'hunter2-payload', { delayMs: 1_000 }),
      undefined,
    );
    bus.setTopicDelayedCapacity('hunter2-topic', undefined);

    // Per-key tier (EB-389).
    bus.setKeyDelayedCapacity('hunter2-topic', 'hunter2-key', 0);
    assert.equal(
      bus.publishDelayed('hunter2-topic', 'hunter2-payload', {
        delayMs: 1_000,
        key: 'hunter2-key',
      }),
      undefined,
    );
    bus.setKeyDelayedCapacity('hunter2-topic', 'hunter2-key', undefined);

    const stats = bus.getStats();
    assert.equal(stats.delayedCapacityRejected, 1);
    assert.equal(stats.topicDelayedCapacityRejected, 1);
    assert.equal(stats.keyDelayedCapacityRejected, 1);
    assert.equal(stats.pendingDelayed, 0);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'delayed-capacity-rejected');
    assert.equal(result.status, 'warn');
    assert.match(
      result.detail,
      /^delayed-capacity rejections since start: 3 delayed schedules refused by a capacity budget \(bus-wide 1, per-topic 1, per-key 1\) /,
    );
    for (const leak of ['hunter2-topic', 'hunter2-key', 'hunter2-payload']) {
      assert.ok(!result.detail.includes(leak), leak);
      assert.ok(!result.suggestion.includes(leak), leak);
    }
    assert.match(result.suggestion, /getStats\(\)\.keyDelayedCapacityRejected$/);

    // Capacity is free again and a new schedule is admitted, but
    // the cumulative counters do not auto-clear: warning stays.
    assert.ok(
      bus.publishDelayed('hunter2-topic', 'admitted', { delayMs: 1_000 }) !== undefined,
    );
    const after = check(bus.exportBusHealth(), 'delayed-capacity-rejected');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /^delayed-capacity rejections since start: 3 /);
  } finally {
    await bus.close();
  }
});

test('bus integration: admitted delayed schedules never warn', async () => {
  const clock = { nowMs: 1_000 };
  const bus = new EventBus({ now: () => clock.nowMs, maxDelayedEntries: 2 });
  try {
    assert.ok(bus.publishDelayed('t', 'a', { delayMs: 1_000 }) !== undefined);
    assert.ok(bus.publishDelayed('t', 'b', { delayMs: 1_000 }) !== undefined);
    const stats = bus.getStats();
    assert.equal(stats.delayedCapacityRejected, 0);
    assert.equal(stats.topicDelayedCapacityRejected, 0);
    assert.equal(stats.keyDelayedCapacityRejected, 0);
    const result = check(bus.exportBusHealth(), 'delayed-capacity-rejected');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no delayed-capacity rejections: 0 delayed schedules refused by a capacity budget since start (bus-wide 0, per-topic 0, per-key 0)',
    );
  } finally {
    await bus.close();
  }
});
