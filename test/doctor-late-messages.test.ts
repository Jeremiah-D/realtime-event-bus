/**
 * Doctor `late-messages` check (EB-694): messages admitted
 * with a business event time older than their topic's
 * event-time watermark (peak event time minus
 * `allowedLatenessMs`, EB-59) are counted in the cumulative
 * `getStats().lateMessages` and still delivered normally.
 * Nothing downstream fails, yet window aggregates that already
 * closed over newer event times may silently absorb stale
 * data while `exportBusHealth()` reported healthy. Cumulative
 * warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693):
 * any total above zero warns, never auto-clears, no threshold,
 * never fails. Read-only: watermark advance and late-delivery
 * semantics are unchanged, and topic names, event times, and
 * payloads never enter the report.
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

test('an old snapshot without the field passes (absent means pre-EB-694)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'late-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no late messages: no counters in this snapshot (it predates EB-694; live stats always carry them, zero when no message ever arrived behind its topic watermark)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero late messages passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ lateMessages: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'late-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no late messages: 0 message(s) admitted behind their topic event-time watermark since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative late messages warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ lateMessages: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'late-messages');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'late messages since start: 3 message(s) admitted with an event time older than their topic watermark (peak event time minus allowedLatenessMs) — late messages are still delivered normally, so nothing downstream failed, but window aggregates that already closed over newer event times may have absorbed stale data, and the counter does not auto-clear when producers resync',
  );
  assert.equal(
    result.suggestion,
    'check producer clocks and event-time assignment for drift or replayed old events (or widen allowedLatenessMs if the lateness is expected); the counter is cumulative and does not auto-clear — and compare getStats().lateMessages',
  );
  for (const c of report.checks) {
    if (c.name !== 'late-messages') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single late message already warns', () => {
  const report = diagnoseBusHealth(baseInput({ lateMessages: { total: 1 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'late-messages');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^late messages since start: 1 message\(s\) /);
});

test('huge counts still only warn (no threshold, never fail)', () => {
  const huge = diagnoseBusHealth(baseInput({ lateMessages: { total: 1_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'late-messages').status, 'warn');
});

test('coexists with alias-retired-publishes without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      lateMessages: { total: 2 },
      aliasRetired: { total: 1 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'late-messages').status, 'warn');
  assert.equal(check(report, 'alias-retired-publishes').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      lateMessages: { total: 0 },
      aliasRetired: { total: 0 },
    }),
  );
  assert.equal(check(clean, 'late-messages').status, 'pass');
  assert.equal(check(clean, 'alias-retired-publishes').status, 'pass');
});

test('the check sits after alias-retired-publishes in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 62);
  assert.equal(
    names.indexOf('late-messages'),
    names.indexOf('alias-retired-publishes') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('late-messages') + 15,
  );
});

test('bus integration: real late messages warn, match getStats, counts only, still deliver, and do not auto-clear', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('hunter2-topic', (msg) => received.push(msg.payload));
    const before = check(bus.exportBusHealth(), 'late-messages');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 message\(s\)/);

    // On-time event times advance the watermark (zero allowed
    // lateness by default, so the watermark is the peak).
    bus.publish('hunter2-topic', 'hunter2-payload-a', { eventTime: 5_000 });
    bus.publish('hunter2-topic', 'hunter2-payload-b', { eventTime: 9_000 });
    await flush();
    assert.equal(bus.getStats().lateMessages, 0);

    // A drifted/replayed producer sends event times behind the
    // watermark: counted late, but still delivered normally.
    bus.publish('hunter2-topic', 'hunter2-payload-c', { eventTime: 4_000 });
    bus.publish('hunter2-topic', 'hunter2-payload-d', { eventTime: 8_999 });
    await flush();
    assert.deepEqual(received, [
      'hunter2-payload-a',
      'hunter2-payload-b',
      'hunter2-payload-c',
      'hunter2-payload-d',
    ]);
    assert.equal(bus.getStats().lateMessages, 2);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'late-messages');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^late messages since start: 2 message\(s\) /);
    for (const leaked of ['hunter2-topic', 'hunter2-payload-c', '4000', '8999']) {
      assert.ok(!result.detail.includes(leaked), leaked);
      assert.ok(!result.suggestion.includes(leaked), leaked);
    }
    assert.match(result.suggestion, /allowedLatenessMs/);
    assert.match(result.suggestion, /getStats\(\)\.lateMessages$/);

    // The producer resyncing stops the counter growing but does
    // not clear it: the warning stays.
    bus.publish('hunter2-topic', 'e', { eventTime: 10_000 });
    await flush();
    assert.equal(bus.getStats().lateMessages, 2);
    const after = check(bus.exportBusHealth(), 'late-messages');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 2 message\(s\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: on-time and plain publishes pass as zero', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (msg) => received.push(msg.payload));
    for (let i = 0; i < 5; i++) bus.publish('t', i, { eventTime: 1_000 + i * 1_000 });
    bus.publish('t', 'plain');
    await flush();
    assert.deepEqual(received, [0, 1, 2, 3, 4, 'plain']);
    assert.equal(bus.getStats().lateMessages, 0);
    const result = check(bus.exportBusHealth(), 'late-messages');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no late messages: 0 message(s) admitted behind their topic event-time watermark since start',
    );
  } finally {
    await bus.close();
  }
});
