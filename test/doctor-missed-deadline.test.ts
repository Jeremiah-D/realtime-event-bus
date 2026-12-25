/**
 * Doctor `missed-deadline` check (EB-685): a message published
 * with an EDF scheduling deadline (`PublishOptions.deadlineMs`
 * without `deadlineAt`, EB-204) that is handed to a handler at
 * or past that deadline is still delivered, stamped
 * `missedDeadline`, and each such hand-off increments the
 * cumulative counter (`getStats().missedDeadlineMessages`, the
 * per-topic sum). The delivery happened, but it missed its
 * scheduling target, and no other check graded that, so once
 * later deliveries landed on time `exportBusHealth()` reported
 * healthy again with no trace deadlines were missed. Cumulative
 * warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684):
 * any total above zero warns, never auto-clears, no threshold,
 * never fails. Read-only: EDF scheduling and deadline semantics
 * are unchanged, and topic names never enter the report.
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

test('an old snapshot without the field passes (absent means pre-EB-685)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'missed-deadline');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no missed EDF deadlines: no counters in this snapshot (it predates EB-685; live stats always carry them, zero when no EDF deadline was ever published or missed)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero missed deadlines pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ missedDeadline: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'missed-deadline');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no missed EDF deadlines: 0 messages handed to a handler at or past their EDF scheduling deadline since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative missed deadlines warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ missedDeadline: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'missed-deadline');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'missed EDF deadlines since start: 3 messages handed to a handler at or past their EDF scheduling deadline — they were still delivered, stamped missedDeadline, but the delivery missed its scheduling target and the counter does not auto-clear when later deliveries land on time',
  );
  assert.equal(
    result.suggestion,
    'investigate why EDF hand-offs are landing late (queue backlog ahead of deadline-carrying messages, slow handlers, deadlines set tighter than the drain can meet, or delayed publishes eating the deadline); the counter is cumulative and does not auto-clear — and compare getStats().missedDeadlineMessages',
  );
  for (const c of report.checks) {
    if (c.name !== 'missed-deadline') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single missed deadline already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ missedDeadline: { total: 1 } }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'missed-deadline').status, 'warn');
  const huge = diagnoseBusHealth(baseInput({ missedDeadline: { total: 1_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'missed-deadline').status, 'warn');
});

test('coexists with hot-key-shed without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      missedDeadline: { total: 2 },
      hotKeyShed: { total: 5 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'missed-deadline').status, 'warn');
  assert.equal(check(report, 'hot-key-shed').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({ missedDeadline: { total: 0 }, hotKeyShed: { total: 0 } }),
  );
  assert.equal(check(clean, 'missed-deadline').status, 'pass');
  assert.equal(check(clean, 'hot-key-shed').status, 'pass');
});

test('the check sits after hot-key-shed in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 57);
  assert.equal(
    names.indexOf('missed-deadline'),
    names.indexOf('hot-key-shed') + 1,
  );
  assert.equal(
    names.indexOf('delayed-capacity-rejected'),
    names.indexOf('missed-deadline') + 1,
  );
});

test('bus integration: a real missed deadline warns, matches getStats, count only, and does not auto-clear', async () => {
  // Determinism as in edf.test.ts: a manually-advanced clock, so
  // the hand-off lands past the EDF deadline when the flush
  // drains instead of racing wall time.
  const clock = { nowMs: 1_000 };
  const bus = new EventBus({ now: () => clock.nowMs });
  try {
    const seen: Array<{ payload: unknown; missed: boolean }> = [];
    bus.subscribe('hunter2-topic', (msg) =>
      seen.push({ payload: msg.payload, missed: msg.missedDeadline === true }),
    );
    assert.equal(check(bus.exportBusHealth(), 'missed-deadline').status, 'pass');
    bus.publish('hunter2-topic', 'hunter2-payload', { deadlineMs: 1_100 });
    clock.nowMs = 1_200; // past the deadline when the flush drains
    await flush();
    await flush();
    // Delivered, not dropped — with the missedDeadline mark.
    assert.deepEqual(seen, [{ payload: 'hunter2-payload', missed: true }]);
    assert.equal(bus.getStats().missedDeadlineMessages, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'missed-deadline');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^missed EDF deadlines since start: 1 /);
    assert.ok(!result.detail.includes('hunter2-topic'));
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-topic'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.missedDeadlineMessages$/);

    // A later on-time EDF delivery does not clear the cumulative
    // counter: the warning stays.
    bus.publish('hunter2-topic', 'on-time', { deadlineMs: 5_000 });
    await flush();
    await flush();
    assert.deepEqual(seen[1], { payload: 'on-time', missed: false });
    assert.equal(bus.getStats().missedDeadlineMessages, 1);
    const after = check(bus.exportBusHealth(), 'missed-deadline');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /^missed EDF deadlines since start: 1 /);
  } finally {
    await bus.close();
  }
});

test('bus integration: on-time EDF delivery never warns', async () => {
  const clock = { nowMs: 1_000 };
  const bus = new EventBus({ now: () => clock.nowMs });
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (msg) => received.push(msg.payload));
    bus.publish('t', 'hello', { deadlineMs: 2_000 });
    clock.nowMs = 1_500;
    await flush();
    await flush();
    assert.deepEqual(received, ['hello']);
    assert.equal(bus.getStats().missedDeadlineMessages, 0);
    const result = check(bus.exportBusHealth(), 'missed-deadline');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no missed EDF deadlines: 0 messages handed to a handler at or past their EDF scheduling deadline since start',
    );
  } finally {
    await bus.close();
  }
});
