/**
 * Doctor `subscriber-queue-dropped` check (EB-696):
 * subscriber backpressure queues shed whole queued messages
 * when a slow consumer saturates them, and the `'block'`
 * tier (EB-83) refuses new arrivals instead of churning the
 * preserved backlog. The cumulative
 * `getStats().droppedMessages` held the shed + refused total
 * (`blockedMessages` its `'block'` subset), but no check
 * graded it: a consumer can lose messages to its own queue
 * and, once the queue drains, `exportBusHealth()` reported
 * healthy with no live trace. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695):
 * a total above zero warns, never auto-clears, no
 * threshold, never fails, and the blocked subset is
 * reported inside the total, never added again. Read-only:
 * backpressure drop/block semantics are unchanged,
 * `shadowDroppedMessages` and `lanes.dropped` are not
 * graded, and subscriber ids, topic names, and payloads
 * never enter the report.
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

test('an old snapshot without the field passes (absent means pre-EB-696)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'subscriber-queue-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no subscriber-queue drops: no counters in this snapshot (it predates EB-696; live stats always carry them, zero when no subscriber queue ever shed or refused a message)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ subscriberQueueDropped: { total: 0, blockedTotal: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'subscriber-queue-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no subscriber-queue drops: 0 message(s) shed or refused by subscriber backpressure queues since start (blocked 0)',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative drops warn degraded, blocked subset inside the total, exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ subscriberQueueDropped: { total: 5, blockedTotal: 2 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'subscriber-queue-dropped');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    "subscriber-queue drops since start: 5 message(s) shed or refused by subscriber backpressure queues (of which 2 refused under the 'block' tier) — each is a whole queued message a slow consumer never received, the blocked count is already included in the total and is not added again, and the counters do not auto-clear when the queues drain",
  );
  assert.equal(
    result.suggestion,
    'find the slow consumer(s) behind the saturated queues and raise queueSize or queueMaxBytes (or revisit the backpressure tier) if the drops are unintended; the counters are cumulative and do not auto-clear — and compare getStats().droppedMessages and getStats().blockedMessages',
  );
  for (const c of report.checks) {
    if (c.name !== 'subscriber-queue-dropped') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single shed with no blocked refusals already warns', () => {
  const report = diagnoseBusHealth(
    baseInput({ subscriberQueueDropped: { total: 1, blockedTotal: 0 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'subscriber-queue-dropped');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^subscriber-queue drops since start: 1 message\(s\) .*\(of which 0 refused/,
  );
});

test('huge counts still only warn (no threshold, never fail)', () => {
  const huge = diagnoseBusHealth(
    baseInput({ subscriberQueueDropped: { total: 1_000_000, blockedTotal: 999_999 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'subscriber-queue-dropped').status, 'warn');
});

test('coexists with stream-join-dropped without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      subscriberQueueDropped: { total: 1, blockedTotal: 0 },
      streamJoinDropped: { lateTotal: 1, evictedTotal: 0 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'subscriber-queue-dropped').status, 'warn');
  assert.equal(check(report, 'stream-join-dropped').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      subscriberQueueDropped: { total: 0, blockedTotal: 0 },
      streamJoinDropped: { lateTotal: 0, evictedTotal: 0 },
    }),
  );
  assert.equal(check(clean, 'subscriber-queue-dropped').status, 'pass');
  assert.equal(check(clean, 'stream-join-dropped').status, 'pass');
});

test('the check sits after stream-join-dropped in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 63);
  assert.equal(
    names.indexOf('subscriber-queue-dropped'),
    names.indexOf('stream-join-dropped') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('subscriber-queue-dropped') + 14,
  );
});

test('bus integration: real shed and blocked refusals warn, match getStats, counts only, and do not auto-clear', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    const sub = bus.subscribe(
      'hunter2-orders',
      (msg) => received.push(msg.payload),
      { queueSize: 2 },
    );
    const before = check(bus.exportBusHealth(), 'subscriber-queue-dropped');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 message\(s\)/);

    // Saturate the queue before any flush: the third publish
    // sheds the oldest queued entry and arms 'block', the
    // next two are refused to preserve the backlog.
    bus.publish('hunter2-orders', 'hunter2-payload-1');
    bus.publish('hunter2-orders', 'hunter2-payload-2');
    bus.publish('hunter2-orders', 'hunter2-payload-3');
    assert.equal(bus.publish('hunter2-orders', 'hunter2-payload-4'), 0);
    assert.equal(bus.publish('hunter2-orders', 'hunter2-payload-5'), 0);
    assert.equal(bus.getStats().droppedMessages, 3);
    assert.equal(bus.getStats().blockedMessages, 2);
    assert.equal(bus.droppedCount(sub.id), 3);
    assert.equal(bus.blockedCount(sub.id), 2);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'subscriber-queue-dropped');
    assert.equal(result.status, 'warn');
    assert.match(
      result.detail,
      /^subscriber-queue drops since start: 3 message\(s\) .*\(of which 2 refused/,
    );
    for (const leaked of ['hunter2-orders', 'hunter2-payload', sub.id]) {
      assert.ok(!result.detail.includes(leaked), leaked);
      assert.ok(!result.suggestion.includes(leaked), leaked);
    }
    assert.match(result.suggestion, /queueSize/);
    assert.match(result.suggestion, /queueMaxBytes/);
    assert.match(result.suggestion, /getStats\(\)\.blockedMessages$/);

    // Draining the queue and delivering cleanly afterwards
    // stops the counters growing but does not clear them.
    await flush();
    assert.deepEqual(received, ['hunter2-payload-2', 'hunter2-payload-3']);
    assert.equal(bus.publish('hunter2-orders', 'hunter2-payload-6'), 1);
    await flush();
    assert.deepEqual(received, [
      'hunter2-payload-2',
      'hunter2-payload-3',
      'hunter2-payload-6',
    ]);
    assert.equal(bus.getStats().droppedMessages, 3);
    assert.equal(bus.getStats().blockedMessages, 2);
    const after = check(bus.exportBusHealth(), 'subscriber-queue-dropped');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 3 message\(s\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: a clean subscriber passes as zero', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('orders', (msg) => received.push(msg.payload), { queueSize: 2 });
    bus.publish('orders', 'm1');
    await flush();
    bus.publish('orders', 'm2');
    await flush();
    assert.deepEqual(received, ['m1', 'm2']);
    assert.equal(bus.getStats().droppedMessages, 0);
    assert.equal(bus.getStats().blockedMessages, 0);
    const result = check(bus.exportBusHealth(), 'subscriber-queue-dropped');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no subscriber-queue drops: 0 message(s) shed or refused by subscriber backpressure queues since start (blocked 0)',
    );
  } finally {
    await bus.close();
  }
});
