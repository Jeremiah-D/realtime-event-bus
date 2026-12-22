/**
 * Doctor `sequence-gaps` check (EB-668): a sequence number a
 * subscriber never received — shed by backpressure, expired by TTL,
 * or shed by topic rate limiting — is counted in
 * `getStats().sequenceGaps` / `TopicStats.sequenceGaps` when a later
 * delivery exposes the jump (redeliveries never count) — but that
 * counter never reached the doctor, so a subscriber silently losing
 * messages kept `exportBusHealth()` reporting healthy. Cumulative
 * warn family (EB-646/649/651/652/656/658/662/665): any total above
 * zero warns, never auto-clears, no threshold, never fails. Detail
 * carries total and per-topic counts only — never payloads.
 * Read-only: gap detection, baselines, and epoch semantics are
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

test('an old snapshot without the field passes (absent means pre-EB-668)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'sequence-gaps');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no sequence gaps: no counters in this snapshot (it predates EB-668; live stats always carry them, zero when no subscriber has observed a missing sequence number)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero gaps passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ sequenceGaps: { total: 0, byTopic: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'sequence-gaps');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no sequence gaps: 0 missing sequence number(s) observed by subscribers since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative gaps warn degraded, byTopic worst first', () => {
  const report = diagnoseBusHealth(
    baseInput({
      sequenceGaps: {
        total: 9,
        byTopic: [
          { topic: 'orders.created', gaps: 2 },
          { topic: 'payments.settled', gaps: 7 },
          { topic: 'idle.topic', gaps: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'sequence-gaps');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'sequence gaps since start: 9 missing sequence number(s) observed by subscribers — messages shed by backpressure, expired by TTL, or shed by topic rate limiting never reached the affected subscribers: topic "payments.settled": 7 gap(s); topic "orders.created": 2 gap(s)',
  );
  assert.equal(
    result.suggestion,
    'inspect the listed topics for backpressure shedding, TTL expiry, or topic rate limiting — compare droppedMessages, expiredMessages, and rateLimitedMessages for the cause; the counter is cumulative and does not auto-clear — and compare getStats().sequenceGaps',
  );
  for (const c of report.checks) {
    if (c.name !== 'sequence-gaps') assert.equal(c.status, 'pass', c.name);
  }
});

test('detail truncates to the worst five topics', () => {
  const byTopic = Array.from({ length: 7 }, (_, i) => ({
    topic: `t${i}`,
    gaps: i + 1,
  }));
  const report = diagnoseBusHealth(
    baseInput({ sequenceGaps: { total: 28, byTopic } }),
  );
  const result = check(report, 'sequence-gaps');
  assert.equal(result.status, 'warn');
  assert.ok(result.detail.includes('(showing 5 of 7 topic(s))'));
  assert.ok(result.detail.includes('topic "t6": 7 gap(s)'));
  assert.ok(result.detail.includes('topic "t2": 3 gap(s)'));
  assert.ok(!result.detail.includes('"t1"'));
  assert.ok(!result.detail.includes('"t0"'));
});

test('a single gap already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(
    baseInput({
      sequenceGaps: { total: 1, byTopic: [{ topic: 't', gaps: 1 }] },
    }),
  );
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'sequence-gaps').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({
      sequenceGaps: {
        total: 1_000_000,
        byTopic: [{ topic: 't', gaps: 1_000_000 }],
      },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'sequence-gaps').status, 'warn');
});

test('the check sits after lineage-cycle-rejections in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 40);
  assert.equal(
    names.indexOf('sequence-gaps'),
    names.indexOf('lineage-cycle-rejections') + 1,
  );
  assert.equal(
    names.indexOf('subscriber-oversize-dropped'),
    names.indexOf('sequence-gaps') + 1,
  );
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
    names.indexOf('delayed-capacity-rejected') + 1,
  );
});

test('bus integration: a backpressure shed counts into the doctor, counts only', async () => {
  const bus = new EventBus();
  try {
    const received: number[] = [];
    bus.subscribe('t', (msg) => received.push(msg.seq), { queueSize: 2 });
    bus.publish('t', 'first');
    await flush(); // baseline: seq 1 delivered
    assert.equal(bus.getStats().sequenceGaps, 0);
    assert.equal(check(bus.exportBusHealth(), 'sequence-gaps').status, 'pass');

    // Three rapid publishes into a capacity-2 queue: seq 2 is evicted.
    bus.publish('t', { token: 'hunter2-payload' });
    bus.publish('t', 'p3');
    bus.publish('t', 'p4');
    await flush();
    assert.deepEqual(received, [1, 3, 4]);
    assert.equal(bus.getStats().sequenceGaps, 1);
    const row = bus.getStats().topics.find((t) => t.topic === 't');
    assert.ok(row !== undefined);
    assert.equal(row.sequenceGaps, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'sequence-gaps');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^sequence gaps since start: 1 /);
    assert.ok(result.detail.includes('topic "t": 1 gap(s)'));
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.sequenceGaps$/);
  } finally {
    await bus.close();
  }
});

test('bus integration: redeliveries do not trigger the check', async () => {
  const bus = new EventBus();
  try {
    const seen: number[] = [];
    bus.subscribeReliable('t', (delivery) => {
      seen.push(delivery.msg.seq);
      if (delivery.redeliveries === 0 && delivery.msg.seq === 1) {
        delivery.nack(); // requeued at the tail; arrives again after seq 2
        return;
      }
      delivery.ack();
    });
    bus.publish('t', 'a'); // seq 1
    bus.publish('t', 'b'); // seq 2
    await flush();
    await flush(); // let the requeued delivery land
    assert.deepEqual(seen, [1, 2, 1]);
    assert.equal(bus.getStats().sequenceGaps, 0);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'healthy');
    assert.equal(
      check(report, 'sequence-gaps').detail,
      'no sequence gaps: 0 missing sequence number(s) observed by subscribers since start',
    );
  } finally {
    await bus.close();
  }
});
