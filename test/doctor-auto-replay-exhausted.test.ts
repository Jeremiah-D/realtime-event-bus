/**
 * Doctor `auto-replay-exhausted` check (EB-675): a dead letter whose
 * auto-replay budget (`DeadLetterOptions.autoReplay`, EB-134) runs
 * out is marked poisoned — the terminal loss point of the
 * reliable-delivery path. The cumulative counter
 * (`getStats().autoReplayExhausted`, incremented in lockstep with
 * `poisoned`) never reached the doctor: `dead-letter-backlog`
 * grades only the live DLQ stock, so once the poisoned entry is
 * replayed by hand, purged, or its subscriber unsubscribes,
 * `exportBusHealth()` reported healthy again and the terminal loss
 * left no trace. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672): any total above
 * zero warns, never auto-clears, no threshold, never fails. No
 * per-topic rows exist for this counter, so the detail carries the
 * count only — never payloads. Read-only: replay scheduling,
 * budget, and poisoning semantics are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

/** Yields until the bus's scheduled microtask flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

/** Sleeps for wall-clock ms (auto-replay backoff uses real timers). */
const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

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

test('an old snapshot without the field passes (absent means pre-EB-675)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'auto-replay-exhausted');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no auto-replay budget exhaustion: no counters in this snapshot (it predates EB-675; live stats always carry them, zero when no dead letter has exhausted its auto-replay budget)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero exhaustion passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ autoReplayExhausted: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'auto-replay-exhausted');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no auto-replay budget exhaustion: 0 dead letter(s) exhausted their auto-replay budget and were marked poisoned since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative exhaustion warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ autoReplayExhausted: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'auto-replay-exhausted');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'auto-replay budget exhaustion since start: 3 dead letter(s) exhausted their auto-replay budget (maxAutoReplayAttempts) and were marked poisoned — no further automatic attempt will deliver them, and clearing the dead-letter queue does not clear this counter',
  );
  assert.equal(
    result.suggestion,
    'inspect the poisoned entries with getDeadLetterMessages(subId) and replay or discard them deliberately, and review the autoReplay budget (maxAutoReplayAttempts and backoff) if exhaustion is unintended; the counter is cumulative and does not auto-clear — and compare getStats().autoReplayExhausted',
  );
  for (const c of report.checks) {
    if (c.name !== 'auto-replay-exhausted') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single exhaustion already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ autoReplayExhausted: { total: 1 } }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'auto-replay-exhausted').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ autoReplayExhausted: { total: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'auto-replay-exhausted').status, 'warn');
});

test('the check sits after subscriber-oversize-dropped in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 58);
  assert.equal(
    names.indexOf('auto-replay-exhausted'),
    names.indexOf('subscriber-oversize-dropped') + 1,
  );
  assert.equal(
    names.indexOf('dlq-expired'),
    names.indexOf('auto-replay-exhausted') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('publish-rate-limited') + 15,
  );
});

test('bus integration: budget exhaustion warns and matches getStats, count only', async () => {
  const bus = new EventBus();
  try {
    const sub = bus.subscribeReliable(
      't',
      () => {
        throw new Error('fail');
      },
      {
        deadLetter: {
          maxRedeliveries: 0,
          autoReplay: { maxAutoReplayAttempts: 0 },
        },
      },
    );
    assert.equal(
      check(bus.exportBusHealth(), 'auto-replay-exhausted').status,
      'pass',
    );
    bus.publish('t', { data: 'hunter2-payload' });
    await flush();
    const stats = bus.getStats();
    assert.equal(stats.autoReplayExhausted, 1);
    assert.equal(stats.poisoned, 1);
    const entries = bus.getDeadLetterMessages(sub.id);
    assert.equal(entries.length, 1);
    assert.equal(entries[0].poisoned, true);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'auto-replay-exhausted');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^auto-replay budget exhaustion since start: 1 /);
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.autoReplayExhausted$/);
  } finally {
    await bus.close();
  }
});

test('bus integration: a replay that succeeds within budget does not warn', async () => {
  const bus = new EventBus();
  try {
    let attempts = 0;
    bus.subscribeReliable(
      't',
      (delivery) => {
        attempts += 1;
        if (attempts === 1) throw new Error('fail once');
        delivery.ack();
      },
      {
        deadLetter: {
          maxRedeliveries: 0,
          autoReplay: { initialDelayMs: 5, maxAutoReplayAttempts: 3 },
        },
      },
    );
    bus.publish('t', 'x');
    await flush();
    await sleep(60);
    await flush();
    assert.equal(attempts, 2);
    const stats = bus.getStats();
    assert.equal(stats.autoReplayed, 1);
    assert.equal(stats.autoReplayExhausted, 0);
    const report = bus.exportBusHealth();
    // EB-701: the one dead-letter enqueue itself now warns
    // cumulatively, so the report is degraded even though the
    // auto-replay succeeded and this check passes.
    assert.equal(report.status, 'degraded');
    assert.equal(check(report, 'dead-lettered-messages').status, 'warn');
    assert.equal(check(report, 'auto-replay-exhausted').status, 'pass');
    assert.equal(
      check(report, 'auto-replay-exhausted').detail,
      'no auto-replay budget exhaustion: 0 dead letter(s) exhausted their auto-replay budget and were marked poisoned since start',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: clearing the DLQ does not clear the warn', async () => {
  const bus = new EventBus();
  try {
    const sub = bus.subscribeReliable(
      't',
      () => {
        throw new Error('fail');
      },
      {
        deadLetter: {
          maxRedeliveries: 0,
          autoReplay: { maxAutoReplayAttempts: 0 },
        },
      },
    );
    bus.publish('t', 'x');
    await flush();
    assert.equal(bus.getStats().autoReplayExhausted, 1);
    assert.equal(
      check(bus.exportBusHealth(), 'auto-replay-exhausted').status,
      'warn',
    );
    // Removing the subscriber drops its DLQ stock entirely — the
    // backlog check self-clears, the cumulative warn must not.
    sub.unsubscribe();
    await flush();
    const report = bus.exportBusHealth();
    assert.equal(check(report, 'dead-letter-backlog').status, 'pass');
    const result = check(report, 'auto-replay-exhausted');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^auto-replay budget exhaustion since start: 1 /);
    assert.equal(report.status, 'degraded');
  } finally {
    await bus.close();
  }
});
