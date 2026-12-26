/**
 * Doctor `ttl-expired-messages` check (EB-697): a queued
 * message whose TTL deadline passes before delivery (topic
 * TTL, per-message `ttlMs`, or the `subscriberTtlMs` cap) is
 * discarded whole and counted in the cumulative
 * `getStats().expiredMessages` / per-topic
 * `TopicStats.expiredMessages`, but no check graded it: a
 * consumer too slow for its TTL silently loses whole
 * messages and, once it catches up, `exportBusHealth()`
 * reported healthy with no live trace. Cumulative warn
 * family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696):
 * a total above zero warns, never auto-clears, no
 * threshold, never fails. The count is queue-entry-level
 * (fan-out to N expiring queues contributes N) and the
 * detail lists the worst topics, truncated to five. Topic
 * names and counts only — payloads and event times never
 * enter the report. Read-only: TTL expiry semantics are
 * unchanged, and retained-snapshot expiry, expiring-soon
 * alerts, DLQ expiry, and subscription-lease expiry are
 * not graded here.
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

test('an old snapshot without the field passes (absent means pre-EB-697)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'ttl-expired-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no TTL-expired messages: no counters in this snapshot (it predates EB-697; live stats always carry them, zero when no queued message ever expired before delivery)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ ttlExpiredMessages: { total: 0, byTopic: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'ttl-expired-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no TTL-expired messages: 0 queued message(s) discarded because their TTL expired before delivery since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative expiries warn degraded, worst topics first, exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({
      ttlExpiredMessages: {
        total: 7,
        byTopic: [
          { topic: 'orders', expired: 2 },
          { topic: 'payments', expired: 5 },
          { topic: 'quiet', expired: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ttl-expired-messages');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'TTL-expired messages since start: 7 queued message(s) discarded because their TTL expired before delivery — each is a whole message a too-slow consumer never received, counted per discarded queue entry (a message fanned out to N subscribers whose queues all expire it contributes N), and the counter does not auto-clear when consumers catch up: topic "payments": 5 expired; topic "orders": 2 expired',
  );
  assert.equal(
    result.suggestion,
    'check the listed topics against consumer speed: widen the topic TTL (setTopicTtl), the per-message ttlMs, or the subscriberTtlMs cap if the expiries are unintended, or speed up / scale out the slow consumer(s); the counter is cumulative and does not auto-clear — and compare getStats().expiredMessages and the per-topic expiredMessages rows',
  );
  for (const c of report.checks) {
    if (c.name !== 'ttl-expired-messages') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single expiry already warns, and the topic list truncates to five', () => {
  const single = diagnoseBusHealth(
    baseInput({
      ttlExpiredMessages: { total: 1, byTopic: [{ topic: 'orders', expired: 1 }] },
    }),
  );
  assert.equal(check(single, 'ttl-expired-messages').status, 'warn');

  const many = diagnoseBusHealth(
    baseInput({
      ttlExpiredMessages: {
        total: 28,
        byTopic: [7, 6, 5, 4, 3, 2, 1].map((n) => ({
          topic: `t${n}`,
          expired: n,
        })),
      },
    }),
  );
  const result = check(many, 'ttl-expired-messages');
  assert.match(result.detail, /\(showing 5 of 7 topic\(s\)\)/);
  assert.match(result.detail, /topic "t7": 7 expired/);
  assert.ok(!result.detail.includes('"t2"'));
  assert.ok(!result.detail.includes('"t1"'));
});

test('huge counts still only warn (no threshold, never fail)', () => {
  const huge = diagnoseBusHealth(
    baseInput({
      ttlExpiredMessages: {
        total: 1_000_000,
        byTopic: [{ topic: 'orders', expired: 1_000_000 }],
      },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'ttl-expired-messages').status, 'warn');
});

test('coexists with subscriber-queue-dropped without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      ttlExpiredMessages: { total: 1, byTopic: [{ topic: 'orders', expired: 1 }] },
      subscriberQueueDropped: { total: 1, blockedTotal: 0 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'ttl-expired-messages').status, 'warn');
  assert.equal(check(report, 'subscriber-queue-dropped').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      ttlExpiredMessages: { total: 0, byTopic: [] },
      subscriberQueueDropped: { total: 0, blockedTotal: 0 },
    }),
  );
  assert.equal(check(clean, 'ttl-expired-messages').status, 'pass');
  assert.equal(check(clean, 'subscriber-queue-dropped').status, 'pass');
});

test('the check sits after subscriber-queue-dropped in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 63);
  assert.equal(
    names.indexOf('ttl-expired-messages'),
    names.indexOf('subscriber-queue-dropped') + 1,
  );
  assert.equal(
    names.indexOf('causal-regressed-messages'),
    names.indexOf('ttl-expired-messages') + 1,
  );
});

test('bus integration: real TTL expiries warn per queue entry, match getStats, counts and topics only, and do not auto-clear', async () => {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now });
  try {
    const received: unknown[] = [];
    // Two subscribers on the same topic: one publish fanned
    // out to both queues, both expire it — queue-entry count 2.
    bus.subscribe('hunter2-orders', (msg) => received.push(msg.payload));
    bus.subscribe('hunter2-orders', (msg) => received.push(msg.payload));
    const before = check(bus.exportBusHealth(), 'ttl-expired-messages');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 queued message\(s\)/);

    bus.publish('hunter2-orders', 'hunter2-payload', { ttlMs: 100 });
    clock.nowMs = 1_200; // past the deadline before the drain judges it
    await flush();
    assert.deepEqual(received, []);
    assert.equal(bus.getStats().expiredMessages, 2);
    assert.equal(
      bus.getStats().topics.find((row) => row.topic === 'hunter2-orders')
        ?.expiredMessages,
      2,
    );

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'ttl-expired-messages');
    assert.equal(result.status, 'warn');
    assert.match(
      result.detail,
      /^TTL-expired messages since start: 2 queued message\(s\) .*topic "hunter2-orders": 2 expired$/,
    );
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /setTopicTtl/);
    assert.match(result.suggestion, /ttlMs/);
    assert.match(result.suggestion, /subscriberTtlMs/);

    // Delivering cleanly afterwards stops the counter growing
    // but does not clear it.
    bus.publish('hunter2-orders', 'fresh', { ttlMs: 10_000 });
    await flush();
    assert.deepEqual(received, ['fresh', 'fresh']);
    assert.equal(bus.getStats().expiredMessages, 2);
    const after = check(bus.exportBusHealth(), 'ttl-expired-messages');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 2 queued message\(s\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: a clean subscriber passes as zero', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('orders', (msg) => received.push(msg.payload));
    bus.publish('orders', 'm1', { ttlMs: 10_000 });
    await flush();
    assert.deepEqual(received, ['m1']);
    assert.equal(bus.getStats().expiredMessages, 0);
    const result = check(bus.exportBusHealth(), 'ttl-expired-messages');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no TTL-expired messages: 0 queued message(s) discarded because their TTL expired before delivery since start',
    );
  } finally {
    await bus.close();
  }
});
