/**
 * Doctor `dead-lettered-messages` check (EB-701): a reliable-
 * subscription message that exhausts its redelivery budget is
 * moved into the dead-letter queue and counted in the
 * cumulative `getStats().deadLetteredMessages`, but no check
 * graded it: `dead-letter-backlog` grades only the live stock
 * still held, so once the DLQ drains (replay, TTL expiry,
 * eviction) `exportBusHealth()` reported healthy again and the
 * historical enqueue volume left no trace. Cumulative warn
 * family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700):
 * a total above zero warns, never auto-clears, no threshold,
 * never fails. Count only: payloads, subscriber ids, and
 * topics never enter the report. Read-only: DLQ enqueue,
 * replay, and eviction semantics are unchanged.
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

test('an old snapshot without the field passes (absent means pre-EB-701)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'dead-lettered-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no dead-lettered messages: no counters in this snapshot (it predates EB-701; live stats always carry them, zero when no message has exhausted its redelivery budget and been moved into a dead-letter queue)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ deadLetteredMessages: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'dead-lettered-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no dead-lettered messages: 0 message(s) exhausted their redelivery budget and were moved into a dead-letter queue since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative enqueues warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ deadLetteredMessages: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'dead-lettered-messages');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'dead-lettered messages since start: 3 message(s) exhausted their redelivery budget and were moved into a dead-letter queue — this is the cumulative enqueue count, not the live backlog (dead-letter-backlog grades what is still held), and draining the queue does not clear this counter',
  );
  assert.equal(
    result.suggestion,
    'check why handlers keep failing through the whole redelivery budget (poison payloads, a broken downstream), inspect getDeadLetterMessages(subId) for what is still held, and replayDeadLetter the recoverable entries once fixed; the counter is cumulative and does not auto-clear — and compare getStats().deadLetteredMessages',
  );
  for (const c of report.checks) {
    if (c.name !== 'dead-lettered-messages') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single enqueue already warns; huge counts still only warn', () => {
  const single = diagnoseBusHealth(baseInput({ deadLetteredMessages: { total: 1 } }));
  assert.equal(check(single, 'dead-lettered-messages').status, 'warn');
  const huge = diagnoseBusHealth(baseInput({ deadLetteredMessages: { total: 1_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'dead-lettered-messages').status, 'warn');
});

test('coexists with dead-letter-backlog without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      deadLetteredMessages: { total: 2 },
      dlqBacklog: [{ subscriberId: 's1', pattern: 't', entries: 2, maxEntries: 100 }],
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'dead-lettered-messages').status, 'warn');
  assert.equal(check(report, 'dead-letter-backlog').status, 'warn');
  // Drained backlog: live stock passes, cumulative enqueue still warns.
  const drained = diagnoseBusHealth(baseInput({ deadLetteredMessages: { total: 2 } }));
  assert.equal(check(drained, 'dead-letter-backlog').status, 'pass');
  assert.equal(check(drained, 'dead-lettered-messages').status, 'warn');
});

test('the check sits after deprecated-schema-publishes in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 61);
  assert.equal(
    names.indexOf('dead-lettered-messages'),
    names.indexOf('deprecated-schema-publishes') + 1,
  );
  assert.equal(
    names.indexOf('topic-rate-limited'),
    names.indexOf('dead-lettered-messages') + 1,
  );
  assert.equal(
    names.indexOf('throttled-messages'),
    names.indexOf('topic-rate-limited') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('throttled-messages') + 5,
  );
});

test('bus integration: a real dead-letter warns, matches getStats, count only, and survives draining', async () => {
  const bus = new EventBus();
  try {
    let failures = 0;
    const received: unknown[] = [];
    const sub = bus.subscribeReliable(
      'hunter2-orders',
      (d) => {
        if (failures < 1) {
          failures += 1;
          d.nack();
          return;
        }
        received.push(d.msg.payload);
        d.ack();
      },
      { ackTimeoutMs: 1000, deadLetter: { maxRedeliveries: 0 } },
    );
    const before = check(bus.exportBusHealth(), 'dead-lettered-messages');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 message\(s\)/);

    bus.publish('hunter2-orders', 'hunter2-poison');
    await flush();
    await flush();
    assert.equal(bus.getStats().deadLetteredMessages, 1);
    assert.equal(bus.getDeadLetterMessages(sub.id).length, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'dead-lettered-messages');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^dead-lettered messages since start: 1 message\(s\) /);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.match(result.suggestion, /replayDeadLetter/);
    assert.match(result.suggestion, /deadLetteredMessages$/);

    // Replay succeeds and drains the DLQ: backlog clears, the
    // cumulative enqueue counter does not.
    const entries = bus.getDeadLetterMessages(sub.id);
    assert.equal(bus.replayDeadLetter(sub.id, entries[0].seq), true);
    await flush();
    await flush();
    assert.deepEqual(received, ['hunter2-poison']);
    assert.equal(bus.getDeadLetterMessages(sub.id).length, 0);
    assert.equal(bus.getStats().deadLetteredMessages, 1);
    const after = bus.exportBusHealth();
    assert.equal(check(after, 'dead-letter-backlog').status, 'pass');
    const still = check(after, 'dead-lettered-messages');
    assert.equal(still.status, 'warn');
    assert.match(still.detail, /since start: 1 message\(s\)/);
  } finally {
    await bus.close();
  }
});
