/**
 * Doctor `throttled-messages` check (EB-703): opt-in adaptive
 * publish-side throttling (`SubscribeOptions.throttle`) sheds
 * messages before enqueue when a slow subscriber's queue is
 * over its high-water mark, counted in the cumulative
 * `getStats().throttledMessages`, but no check graded it: a
 * consumer too slow for its offered load kept losing messages
 * at the publish side (surfacing as sequence gaps) while
 * `exportBusHealth()` reported healthy. Distinct from
 * `subscriber-queue-dropped` (post-enqueue queue shed): the
 * throttled shed never reaches the queue, so the two counters
 * never double-count. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700/701/702):
 * a total above zero warns, never auto-clears, no threshold,
 * never fails. Count only: payloads and subscriber ids never
 * enter the report, and the live `throttledSubscribers` count
 * is suggestion evidence, not graded itself. Read-only:
 * throttle engage, bucket, and disengage semantics are
 * unchanged.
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

test('an old snapshot without the field passes (absent means pre-EB-703)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'throttled-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no throttled messages: no counters in this snapshot (it predates EB-703; live stats always carry them, zero when no adaptive publish-side throttling ever shed)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ throttledMessages: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'throttled-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no throttled messages: 0 message(s) shed by adaptive publish-side throttling before enqueue since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative shed warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ throttledMessages: { total: 5 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'throttled-messages');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'throttled messages since start: 5 message(s) shed by adaptive publish-side throttling before enqueue because a slow subscriber queue was over its high-water mark — those messages never reached the queue and surface as sequence gaps, this shed is distinct from subscriber-queue-dropped (post-enqueue queue shed) so the two do not double-count, and the counter does not auto-clear when throttling disengages',
  );
  assert.equal(
    result.suggestion,
    'check slow consumers whose queues cross the high-water mark and whether their throttle bounds still match drain speed, tuning via setThrottle if the shed is unintended (or speed up / scale the consumer); compare getStats().throttledSubscribers for how many subscribers are throttled right now and getStats().throttledMessages over time — the counter is cumulative and does not auto-clear',
  );
  for (const c of report.checks) {
    if (c.name !== 'throttled-messages') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single shed already warns; huge counts still only warn, never fail', () => {
  const single = diagnoseBusHealth(baseInput({ throttledMessages: { total: 1 } }));
  assert.equal(check(single, 'throttled-messages').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ throttledMessages: { total: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'throttled-messages').status, 'warn');
});

test('coexists with subscriber-queue-dropped without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      throttledMessages: { total: 3 },
      subscriberQueueDropped: { total: 2, blockedTotal: 1 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'throttled-messages').status, 'warn');
  assert.equal(check(report, 'subscriber-queue-dropped').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      throttledMessages: { total: 0 },
      subscriberQueueDropped: { total: 0, blockedTotal: 0 },
    }),
  );
  assert.equal(check(clean, 'throttled-messages').status, 'pass');
  assert.equal(check(clean, 'subscriber-queue-dropped').status, 'pass');
});

test('the check sits after topic-rate-limited in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 62);
  assert.equal(
    names.indexOf('throttled-messages'),
    names.indexOf('topic-rate-limited') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('throttled-messages') + 6,
  );
});

test('bus integration: a real throttle shed warns, matches getStats, count only, and does not auto-clear', async () => {
  // Manually-advanced clock so throttle engagement and the
  // token bucket are deterministic (mirrors test/throttle.test.ts).
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now });
  try {
    const received: unknown[] = [];
    const sub = bus.subscribe('orders', (msg) => received.push(msg.payload), {
      queueSize: 100,
      throttle: { initialRatePerSec: 2, minRatePerSec: 1 },
    });
    const before = check(bus.exportBusHealth(), 'throttled-messages');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 message\(s\)/);

    // 80 publishes hit the high-water mark and engage the
    // throttle; the bucket then holds 2 tokens, so 2 of the
    // next 5 pass and 3 are shed before enqueue.
    for (let i = 0; i < 80; i += 1) bus.publish('orders', i);
    assert.equal(bus.getStats().throttledSubscribers, 1);
    const accepted: number[] = [];
    for (let i = 0; i < 5; i += 1) accepted.push(bus.publish('orders', `hunter2-${i}`));
    assert.deepEqual(accepted, [1, 1, 0, 0, 0]);
    assert.equal(bus.getStats().throttledMessages, 3);
    assert.equal(bus.throttledCount(sub.id), 3);
    // Shed before enqueue: the queue itself dropped nothing,
    // so subscriber-queue-dropped stays clean (no double-count).
    assert.equal(bus.droppedCount(sub.id), 0);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'throttled-messages');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^throttled messages since start: 3 message\(s\) /);
    assert.match(result.detail, /before enqueue/);
    assert.match(result.detail, /subscriber-queue-dropped \(post-enqueue queue shed\)/);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.ok(!result.detail.includes(sub.id));
    assert.ok(!result.suggestion.includes(sub.id));
    assert.match(result.suggestion, /setThrottle/);
    assert.match(result.suggestion, /getStats\(\)\.throttledSubscribers/);
    assert.equal(check(report, 'subscriber-queue-dropped').status, 'pass');

    // Draining disengages the throttle and clearing it via
    // setThrottle admits at full speed again; the cumulative
    // counter (and the warning) stays.
    await flush();
    assert.equal(received.length, 82);
    assert.equal(bus.getStats().throttledSubscribers, 0);
    bus.setThrottle(sub.id, null);
    assert.equal(bus.publish('orders', 'after'), 1);
    await flush();
    assert.equal(bus.getStats().throttledMessages, 3);
    const after = check(bus.exportBusHealth(), 'throttled-messages');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 3 message\(s\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: a throttled subscriber that never sheds passes as zero', async () => {
  const bus = new EventBus();
  try {
    bus.subscribe('orders', () => {}, { queueSize: 100, throttle: true });
    assert.equal(bus.publish('orders', 'a'), 1);
    assert.equal(bus.publish('orders', 'b'), 1);
    await flush();
    assert.equal(bus.getStats().throttledMessages, 0);
    assert.equal(bus.getStats().throttledSubscribers, 0);
    const result = check(bus.exportBusHealth(), 'throttled-messages');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no throttled messages: 0 message(s) shed by adaptive publish-side throttling before enqueue since start',
    );
  } finally {
    await bus.close();
  }
});
