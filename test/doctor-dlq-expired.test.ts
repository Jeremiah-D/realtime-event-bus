/**
 * Doctor `dlq-expired` check (EB-677): a dead letter that outlives
 * its TTL (`DeadLetterOptions.maxAgeMs`, EB-145) is dropped by the
 * lazy sweep — including entries that expired while awaiting
 * approval (EB-233) — and can never be replayed. The cumulative
 * counter (`getStats().dlqExpiredMessages`) never reached the
 * doctor: `dead-letter-backlog` grades only the live DLQ stock, so
 * once the expired entries are swept, `exportBusHealth()` reported
 * healthy again and the terminal loss left no trace — the same
 * blind spot EB-675 closed for auto-replay exhaustion, on the TTL
 * path that needs no auto-replay configuration. Cumulative warn
 * family (EB-646/649/651/652/656/658/662/665/668/672/675): any
 * total above zero warns, never auto-clears, no threshold, never
 * fails. No per-topic rows exist for this counter, so the detail
 * carries the count only — never payloads. Read-only: TTL, sweep,
 * and replay semantics are unchanged; the doctor does not sweep.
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

test('an old snapshot without the field passes (absent means pre-EB-677)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'dlq-expired');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no dead-letter TTL expirations: no counters in this snapshot (it predates EB-677; live stats always carry them, zero when no dead letter has expired past its maxAgeMs TTL)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero expirations pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ dlqExpired: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'dlq-expired');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no dead-letter TTL expirations: 0 dead letter(s) expired past their maxAgeMs TTL and were dropped since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative expirations warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ dlqExpired: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'dlq-expired');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'dead-letter TTL expirations since start: 3 dead letter(s) expired past their maxAgeMs TTL and were dropped — expired entries can never be replayed, and draining the dead-letter queue does not clear this counter',
  );
  assert.equal(
    result.suggestion,
    'review the DeadLetterOptions.maxAgeMs TTL against how quickly dead letters are actually triaged, and replay entries before they expire if the loss is unintended; the counter is cumulative and does not auto-clear — and compare getStats().dlqExpiredMessages',
  );
  for (const c of report.checks) {
    if (c.name !== 'dlq-expired') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single expiration already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ dlqExpired: { total: 1 } }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'dlq-expired').status, 'warn');
  const huge = diagnoseBusHealth(baseInput({ dlqExpired: { total: 1_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'dlq-expired').status, 'warn');
});

test('the check sits after auto-replay-exhausted in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 40);
  assert.equal(
    names.indexOf('dlq-expired'),
    names.indexOf('auto-replay-exhausted') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('delayed-capacity-rejected') + 1,
  );
});

test('bus integration: a real TTL expiry warns and matches getStats, count only', async () => {
  let nowMs = 1_000;
  const bus = new EventBus({ now: () => nowMs });
  try {
    const sub = bus.subscribeReliable(
      't',
      (d) => {
        d.nack();
      },
      { deadLetter: { maxRedeliveries: 0, maxAgeMs: 1_000 } },
    );
    bus.publish('t', { data: 'hunter2-payload' });
    await flush();
    await flush();
    assert.equal(bus.getDeadLetterMessages(sub.id).length, 1);
    assert.equal(bus.getStats().dlqExpiredMessages, 0);
    assert.equal(check(bus.exportBusHealth(), 'dlq-expired').status, 'pass');
    // Past the TTL, the query lazily sweeps the entry and counts it.
    nowMs += 1_000;
    assert.deepEqual(bus.getDeadLetterMessages(sub.id), []);
    assert.equal(bus.getStats().dlqExpiredMessages, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'dlq-expired');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^dead-letter TTL expirations since start: 1 /);
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.dlqExpiredMessages$/);
  } finally {
    await bus.close();
  }
});

test('bus integration: without maxAgeMs the check never warns', async () => {
  let nowMs = 1_000;
  const bus = new EventBus({ now: () => nowMs });
  try {
    const sub = bus.subscribeReliable(
      't',
      (d) => {
        d.nack();
      },
      { deadLetter: { maxRedeliveries: 0 } },
    );
    bus.publish('t', 'x');
    await flush();
    await flush();
    assert.equal(bus.getDeadLetterMessages(sub.id).length, 1);
    nowMs += 86_400_000;
    assert.equal(bus.getDeadLetterMessages(sub.id).length, 1);
    assert.equal(bus.getStats().dlqExpiredMessages, 0);
    const result = check(bus.exportBusHealth(), 'dlq-expired');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no dead-letter TTL expirations: 0 dead letter(s) expired past their maxAgeMs TTL and were dropped since start',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: draining the DLQ does not clear the warn', async () => {
  let nowMs = 1_000;
  const bus = new EventBus({ now: () => nowMs });
  try {
    const sub = bus.subscribeReliable(
      't',
      (d) => {
        d.nack();
      },
      { deadLetter: { maxRedeliveries: 0, maxAgeMs: 1_000 } },
    );
    bus.publish('t', 'x');
    await flush();
    await flush();
    nowMs += 1_000;
    assert.deepEqual(bus.getDeadLetterMessages(sub.id), []);
    assert.equal(bus.getStats().dlqExpiredMessages, 1);
    // The DLQ stock is empty — the backlog check self-clears, the
    // cumulative warn must not, even after the subscriber leaves.
    sub.unsubscribe();
    await flush();
    const report = bus.exportBusHealth();
    assert.equal(check(report, 'dead-letter-backlog').status, 'pass');
    const result = check(report, 'dlq-expired');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^dead-letter TTL expirations since start: 1 /);
    assert.equal(report.status, 'degraded');
  } finally {
    await bus.close();
  }
});
