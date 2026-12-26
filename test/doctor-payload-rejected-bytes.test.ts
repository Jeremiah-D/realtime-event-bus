/**
 * Doctor `payload-rejected-bytes` check (EB-708): a publish
 * over its topic's payload-size cap (`setTopicMaxPayloadBytes`,
 * EB-120) is refused at admission and its JSON UTF-8 byte size
 * is summed into the cumulative
 * `getStats().payloadRejectedBytes` / per-topic
 * `TopicStats.payloadRejectedBytes`, but no check graded it:
 * producers persistently sending oversized payloads lose every
 * such publish — never admitted, no sequence number consumed,
 * never delivered, invisible to gap detection — while
 * `exportBusHealth()` reports healthy, and once they slim down
 * no live signal remains. Cumulative family: any byte total
 * since start warns, never fails, and does not auto-clear when
 * payloads shrink or the cap is raised. The total is bytes,
 * not a message count. Topic names and byte counts only:
 * payloads and publisher identities never enter the report,
 * and the shared `rejectedMessages` admission total is not
 * graded here. Read-only: payload-cap admission semantics are
 * unchanged.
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

/** UTF-8 JSON byte size of a payload, as the admission gate measures it. */
const bytesOf = (payload: unknown): number =>
  Buffer.byteLength(JSON.stringify(payload), 'utf8');

test('an old snapshot without the field passes (absent means pre-EB-708)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'payload-rejected-bytes');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no payload-rejected bytes: no counters in this snapshot (it predates EB-708; live stats always carry them, zero when no publish was ever rejected by a per-topic payload-size cap)',
  );
  assert.equal(result.suggestion, 'none');
});

test('a zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ payloadRejectedBytes: { totalBytes: 0, byTopic: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'payload-rejected-bytes');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no payload-rejected bytes: 0 byte(s) of publish payload rejected by per-topic payload-size caps since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('a positive byte total warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({
      payloadRejectedBytes: {
        totalBytes: 25,
        byTopic: [
          { topic: 'orders', bytes: 11 },
          { topic: 'payments', bytes: 14 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'payload-rejected-bytes');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'payload-rejected bytes since start: 25 byte(s) of publish payload rejected at admission by per-topic payload-size caps (setTopicMaxPayloadBytes) — this is a byte total (the JSON UTF-8 sizes of the rejected payloads), not a message count, and each rejected publish was never admitted: it consumed no sequence number and was never delivered; the counter does not auto-clear when producers slim down or the cap is raised: topic "payments": 14 byte(s); topic "orders": 11 byte(s)',
  );
  assert.equal(
    result.suggestion,
    'slim the producer payloads on the listed topics (drop or compress the oversized fields) or revisit the setTopicMaxPayloadBytes cap if the limit sits below legitimate payload sizes; the counter is cumulative and does not auto-clear — and compare getStats().payloadRejectedBytes and the per-topic payloadRejectedBytes rows',
  );
  for (const c of report.checks) {
    if (c.name !== 'payload-rejected-bytes') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single rejected byte already warns; a huge total still only warns, never fails', () => {
  const single = diagnoseBusHealth(
    baseInput({
      payloadRejectedBytes: { totalBytes: 1, byTopic: [{ topic: 'orders', bytes: 1 }] },
    }),
  );
  assert.equal(single.status, 'degraded');
  assert.equal(check(single, 'payload-rejected-bytes').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({
      payloadRejectedBytes: {
        totalBytes: 1_000_000_000,
        byTopic: [{ topic: 'orders', bytes: 1_000_000_000 }],
      },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'payload-rejected-bytes').status, 'warn');
});

test('the topic list sorts worst-first by bytes and truncates to five', () => {
  const report = diagnoseBusHealth(
    baseInput({
      payloadRejectedBytes: {
        totalBytes: 280,
        byTopic: [70, 60, 50, 40, 30, 20, 10].map((n) => ({
          topic: `t${n}`,
          bytes: n,
        })),
      },
    }),
  );
  const result = check(report, 'payload-rejected-bytes');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /not a message count/);
  assert.match(result.detail, /\(showing 5 of 7 topic\(s\)\)/);
  assert.match(result.detail, /topic "t70": 70 byte\(s\); topic "t60": 60 byte\(s\)/);
  assert.ok(!result.detail.includes('"t20"'));
  assert.ok(!result.detail.includes('"t10"'));
});

test('zero-byte rows are filtered and an empty topic list adds no suffix', () => {
  const filtered = diagnoseBusHealth(
    baseInput({
      payloadRejectedBytes: {
        totalBytes: 11,
        byTopic: [
          { topic: 'quiet', bytes: 0 },
          { topic: 'orders', bytes: 11 },
        ],
      },
    }),
  );
  const filteredResult = check(filtered, 'payload-rejected-bytes');
  assert.match(filteredResult.detail, /: topic "orders": 11 byte\(s\)$/);
  assert.ok(!filteredResult.detail.includes('quiet'));

  const bare = diagnoseBusHealth(
    baseInput({ payloadRejectedBytes: { totalBytes: 11, byTopic: [] } }),
  );
  const bareResult = check(bare, 'payload-rejected-bytes');
  assert.equal(bareResult.status, 'warn');
  assert.match(bareResult.detail, /cap is raised$/);
});

test('the check sits after shadow-dropped-messages in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 63);
  assert.equal(
    names.indexOf('payload-rejected-bytes'),
    names.indexOf('shadow-dropped-messages') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('payload-rejected-bytes') + 2,
  );
});

test('bus integration: oversized publishes warn with exact bytes, no payload leak, no auto-clear', async () => {
  const bus = new EventBus();
  const received: unknown[] = [];
  try {
    bus.subscribe('orders', (m) => received.push(m.payload));
    bus.subscribe('payments', (m) => received.push(m.payload));
    const before = check(bus.exportBusHealth(), 'payload-rejected-bytes');
    assert.equal(before.status, 'pass');
    assert.equal(
      before.detail,
      'no payload-rejected bytes: 0 byte(s) of publish payload rejected by per-topic payload-size caps since start',
    );

    // Cap both topics at 10 bytes; both payloads exceed it and
    // are refused at admission (publish returns 0, nothing is
    // delivered, no sequence number is consumed).
    bus.setTopicMaxPayloadBytes('orders', 10);
    bus.setTopicMaxPayloadBytes('payments', 10);
    const ordersPayload = 'hunter2-oversized';
    const paymentsPayload = { note: 'hunter2-even-bigger-payload' };
    assert.equal(bus.publish('orders', ordersPayload), 0);
    assert.equal(bus.publish('payments', paymentsPayload), 0);
    // An in-cap publish still flows.
    assert.equal(bus.publish('orders', { a: 'x' }), 1);
    await flush();
    assert.deepEqual(received, [{ a: 'x' }]);

    const expectedOrders = bytesOf(ordersPayload);
    const expectedPayments = bytesOf(paymentsPayload);
    const stats = bus.getStats();
    assert.equal(stats.payloadRejectedBytes, expectedOrders + expectedPayments);
    assert.equal(
      stats.topics.find((t) => t.topic === 'orders')?.payloadRejectedBytes,
      expectedOrders,
    );
    assert.equal(
      stats.topics.find((t) => t.topic === 'payments')?.payloadRejectedBytes,
      expectedPayments,
    );

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'payload-rejected-bytes');
    assert.equal(result.status, 'warn');
    assert.match(
      result.detail,
      new RegExp(`^payload-rejected bytes since start: ${expectedOrders + expectedPayments} byte`),
    );
    assert.match(result.detail, /not a message count/);
    assert.match(result.detail, /never admitted/);
    // Worst topic first, topic names and byte counts only.
    assert.ok(
      result.detail.indexOf(`topic "payments": ${expectedPayments} byte(s)`) <
        result.detail.indexOf(`topic "orders": ${expectedOrders} byte(s)`),
    );
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.match(result.suggestion, /setTopicMaxPayloadBytes/);
    assert.match(result.suggestion, /getStats\(\)\.payloadRejectedBytes/);

    // Raising the caps and publishing successfully does not
    // clear the cumulative byte counter.
    bus.setTopicMaxPayloadBytes('orders', 10_000);
    bus.setTopicMaxPayloadBytes('payments', 10_000);
    assert.equal(bus.publish('orders', ordersPayload), 1);
    await flush();
    const after = check(bus.exportBusHealth(), 'payload-rejected-bytes');
    assert.equal(after.status, 'warn');
    assert.match(
      after.detail,
      new RegExp(`^payload-rejected bytes since start: ${expectedOrders + expectedPayments} byte`),
    );
  } finally {
    await bus.close();
  }
});
