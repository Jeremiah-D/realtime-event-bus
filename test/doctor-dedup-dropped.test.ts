/**
 * Doctor `dedup-dropped` check (EB-682): a `deduplicateMessages`
 * subscriber suppresses a repeat arrival of the same `messageId`
 * inside its dedup window, and each suppression increments the
 * cumulative counter (`getStats().dedupDropped`). The drop itself
 * is dedup working as configured — the first copy was delivered,
 * nothing is lost — but a nonzero total proves duplicates are
 * reaching the bus (an upstream redelivery or a double publish),
 * and no other check grades that, so once the duplicates stopped
 * `exportBusHealth()` reported healthy again with no trace.
 * Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681):
 * any total above zero warns, never auto-clears, no threshold,
 * never fails. Read-only: dedup window semantics and per-topic
 * `TopicStats.dedupDropped` rows are unchanged.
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

test('an old snapshot without the field passes (absent means pre-EB-682)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'dedup-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no dedup drops: no counters in this snapshot (it predates EB-682; live stats always carry them, zero when no duplicate delivery has been suppressed)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero drops pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ dedupDropped: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'dedup-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no dedup drops: 0 duplicate deliveries suppressed by subscription dedup windows since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative drops warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ dedupDropped: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'dedup-dropped');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'dedup drops since start: 3 duplicate deliveries suppressed by subscription dedup windows — dedup worked as configured and the first copy was delivered, but duplicates are reaching the bus and the counter does not auto-clear when they stop',
  );
  assert.equal(
    result.suggestion,
    'inspect why the same messageId arrives more than once (an upstream redelivery or a double publish) if the duplicates are unintended; the counter is cumulative and does not auto-clear — and compare getStats().dedupDropped',
  );
  for (const c of report.checks) {
    if (c.name !== 'dedup-dropped') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single drop already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ dedupDropped: { total: 1 } }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'dedup-dropped').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ dedupDropped: { total: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'dedup-dropped').status, 'warn');
});

test('coexists with barrier-overflowed without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      dedupDropped: { total: 2 },
      barrierOverflowed: { total: 5 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'dedup-dropped').status, 'warn');
  assert.equal(check(report, 'barrier-overflowed').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({ dedupDropped: { total: 0 }, barrierOverflowed: { total: 0 } }),
  );
  assert.equal(check(clean, 'dedup-dropped').status, 'pass');
  assert.equal(check(clean, 'barrier-overflowed').status, 'pass');
});

test('the check sits after barrier-overflowed in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 40);
  assert.equal(
    names.indexOf('dedup-dropped'),
    names.indexOf('barrier-overflowed') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('delayed-capacity-rejected') + 1,
  );
});

test('bus integration: a real suppressed duplicate warns and matches getStats, count only', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (m) => received.push(m.payload), {
      deduplicateMessages: true,
    });
    assert.equal(check(bus.exportBusHealth(), 'dedup-dropped').status, 'pass');
    bus.publish('t', { data: 'hunter2-payload' }, { messageId: 'm1-secret-id' });
    bus.publish('t', { data: 'hunter2-payload' }, { messageId: 'm1-secret-id' });
    bus.publish('t', 'other', { messageId: 'm2' });
    await flush();
    assert.equal(bus.getStats().dedupDropped, 1);
    // Dedup loses the duplicate, not the data: first copy delivered.
    assert.equal(received.length, 2);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'dedup-dropped');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^dedup drops since start: 1 /);
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.detail.includes('m1-secret-id'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('m1-secret-id'));
    assert.match(result.suggestion, /getStats\(\)\.dedupDropped$/);
  } finally {
    await bus.close();
  }
});

test('bus integration: no dedup subscriber, and distinct ids, never warn', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('plain', (m) => received.push(m.payload));
    bus.subscribe('dedup-topic', (m) => received.push(m.payload), {
      deduplicateMessages: true,
    });
    // Same id twice on the plain topic: no dedup window, no drop.
    bus.publish('plain', 'x', { messageId: 'm1' });
    bus.publish('plain', 'x', { messageId: 'm1' });
    bus.publish('dedup-topic', 'a', { messageId: 'm1' });
    bus.publish('dedup-topic', 'b', { messageId: 'm2' });
    await flush();
    assert.equal(bus.getStats().dedupDropped, 0);
    const result = check(bus.exportBusHealth(), 'dedup-dropped');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no dedup drops: 0 duplicate deliveries suppressed by subscription dedup windows since start',
    );
  } finally {
    await bus.close();
  }
});
