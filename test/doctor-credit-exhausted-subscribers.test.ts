/**
 * Doctor `credit-exhausted-subscribers` check (EB-709):
 * credit-based flow control (`grantCredits`, EB-117) holds
 * delivery once a subscriber's balance reaches zero, counted
 * live in `getStats().creditExhaustedSubscribers`. The doctor
 * already graded the other operator holds — `paused-topics`
 * (EB-625), `maintenance-mode` (EB-638), `paused-groups`
 * (EB-706) — but not this one: a subscriber whose credit
 * nobody re-grants keeps its backlog queued and growing
 * toward backpressure shed while `exportBusHealth()` reports
 * healthy, and with no `onCreditExhausted` callback installed
 * (EB-438) the hold is completely silent. Live-state grading
 * like `paused-groups`, not cumulative: the hold itself sheds
 * nothing, so any exhausted subscriber warns, never fails,
 * and re-granting credit self-clears the check. Count only:
 * subscriber ids, patterns, and payloads never enter the
 * report, and the pacing live counts (`shapedSubscribers`,
 * `rampingSubscribers`) are not graded. Read-only: credit
 * balance, hold, and callback semantics are unchanged and no
 * audit action is added.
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

test('an old snapshot without the field passes (absent means pre-EB-709)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'credit-exhausted-subscribers');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no credit-exhausted subscribers: no counters in this snapshot (it predates EB-709; live stats always carry them, zero when no subscriber is out of delivery credit)',
  );
  assert.equal(result.suggestion, 'none');
});

test('a zero live count passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ creditExhaustedSubscribers: { count: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'credit-exhausted-subscribers');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no credit-exhausted subscribers: 0 subscriber(s) currently out of delivery credit',
  );
  assert.equal(result.suggestion, 'none');
});

test('exhausted subscribers warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ creditExhaustedSubscribers: { count: 3 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'credit-exhausted-subscribers');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '3 subscriber(s) currently out of delivery credit: their credit balance reached zero through deliveries, so further delivery is held while their backlog stays queued under their normal backpressure policy — the hold itself sheds nothing, but the backlog only grows until credit is granted again; this is a live count, so re-granting credit clears it (unlike the cumulative shed totals)',
  );
  assert.equal(
    result.suggestion,
    'grantCredits the exhausted subscriber(s) more credit if the hold is no longer intended, or confirm the hold is intended and watch their backlog growth before it reaches backpressure shed; compare getStats().creditExhaustedSubscribers and check whether an onCreditExhausted callback is installed, since without one the exhaustion is silent',
  );
  for (const c of report.checks) {
    if (c.name !== 'credit-exhausted-subscribers') {
      assert.equal(c.status, 'pass', c.name);
    }
  }
});

test('a single exhausted subscriber already warns; many still only warn, never fail', () => {
  const single = diagnoseBusHealth(
    baseInput({ creditExhaustedSubscribers: { count: 1 } }),
  );
  assert.equal(single.status, 'degraded');
  assert.equal(check(single, 'credit-exhausted-subscribers').status, 'warn');
  const many = diagnoseBusHealth(
    baseInput({ creditExhaustedSubscribers: { count: 500 } }),
  );
  assert.equal(many.status, 'degraded');
  assert.equal(check(many, 'credit-exhausted-subscribers').status, 'warn');
});

test('the check sits after payload-rejected-bytes in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 63);
  assert.equal(
    names.indexOf('credit-exhausted-subscribers'),
    names.indexOf('payload-rejected-bytes') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('credit-exhausted-subscribers') + 1,
  );
});

test('bus integration: exhaustion warns count-only, re-granting credit self-clears', async () => {
  const bus = new EventBus();
  const seen: unknown[] = [];
  try {
    // No onCreditExhausted callback: without the doctor this
    // hold would be completely silent.
    const sub = bus.subscribe('jobs.secret-pattern', (m) =>
      seen.push(m.payload),
    );
    const before = check(bus.exportBusHealth(), 'credit-exhausted-subscribers');
    assert.equal(before.status, 'pass');
    assert.equal(
      before.detail,
      'no credit-exhausted subscribers: 0 subscriber(s) currently out of delivery credit',
    );

    bus.grantCredits(sub.id, 2);
    for (let i = 0; i < 5; i++) bus.publish('jobs.secret-pattern', `hunter2-${i}`);
    await flush();
    assert.deepEqual(seen, ['hunter2-0', 'hunter2-1']);
    assert.equal(bus.getStats().creditExhaustedSubscribers, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'credit-exhausted-subscribers');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^1 subscriber\(s\) currently out of delivery credit: /);
    assert.match(result.detail, /re-granting credit clears it/);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.ok(!result.detail.includes('jobs.secret-pattern'));
    assert.ok(!result.suggestion.includes('jobs.secret-pattern'));
    assert.ok(!result.detail.includes(sub.id));
    assert.match(result.suggestion, /grantCredits/);
    assert.match(result.suggestion, /getStats\(\)\.creditExhaustedSubscribers/);
    assert.match(result.suggestion, /onCreditExhausted/);

    // Re-granting removes the condition itself: the held
    // backlog drains and the live check passes again.
    bus.grantCredits(sub.id, 10);
    await flush();
    assert.deepEqual(seen, [
      'hunter2-0',
      'hunter2-1',
      'hunter2-2',
      'hunter2-3',
      'hunter2-4',
    ]);
    assert.equal(bus.getStats().creditExhaustedSubscribers, 0);
    const after = check(bus.exportBusHealth(), 'credit-exhausted-subscribers');
    assert.equal(after.status, 'pass');
    assert.equal(
      after.detail,
      'no credit-exhausted subscribers: 0 subscriber(s) currently out of delivery credit',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: never-granted subscribers are unlimited and never counted', async () => {
  const bus = new EventBus();
  const seen: unknown[] = [];
  try {
    bus.subscribe('open', (m) => seen.push(m.payload));
    const credited = bus.subscribe('open', () => {});
    bus.grantCredits(credited.id, 1);
    bus.publish('open', 'a');
    bus.publish('open', 'b');
    await flush();
    // The unlimited subscriber received both; only the
    // credited one sits exhausted.
    assert.deepEqual(seen, ['a', 'b']);
    assert.equal(bus.getStats().creditExhaustedSubscribers, 1);
    const result = check(bus.exportBusHealth(), 'credit-exhausted-subscribers');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^1 subscriber\(s\) /);
    // Drain the held backlog so close() does not wait out the
    // drain timeout on the credit-held queue.
    bus.grantCredits(credited.id, 10);
    await flush();
  } finally {
    await bus.close();
  }
});
