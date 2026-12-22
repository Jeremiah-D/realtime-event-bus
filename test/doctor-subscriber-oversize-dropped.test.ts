/**
 * Doctor `subscriber-oversize-dropped` check (EB-672): a delivery
 * that exceeds a subscriber's payload-size cap
 * (`SubscribeOptions.subscriberMaxPayloadBytes`, EB-208) is skipped
 * whole and the subscriber's per-topic baseline advances over it,
 * so it is invisible to sequence-gap detection — the EB-668
 * `sequence-gaps` check can never see this loss. The cumulative
 * counter (`getStats().subscriberOversizeDropped` /
 * `TopicStats.subscriberOversizeDropped`) never reached the doctor,
 * so a cap configured too small kept `exportBusHealth()` reporting
 * healthy while whole messages were silently lost. Cumulative warn
 * family (EB-646/649/651/652/656/658/662/665/668): any total above
 * zero warns, never auto-clears, no threshold, never fails. Detail
 * carries total and per-topic counts only — never payloads.
 * Read-only: cap evaluation, baseline advancement, and counting
 * semantics are unchanged.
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

/** A payload whose JSON UTF-8 encoding is exactly `size` bytes. */
const sizedPayload = (size: number) => ({ data: 'x'.repeat(Math.max(0, size - 11)) });

test('an old snapshot without the field passes (absent means pre-EB-672)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'subscriber-oversize-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no subscriber oversize drops: no counters in this snapshot (it predates EB-672; live stats always carry them, zero when no delivery has exceeded a subscriber payload-size cap)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero drops passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ subscriberOversizeDropped: { total: 0, byTopic: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'subscriber-oversize-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no subscriber oversize drops: 0 delivery(ies) skipped for exceeding a subscriber payload-size cap since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative drops warn degraded, byTopic worst first', () => {
  const report = diagnoseBusHealth(
    baseInput({
      subscriberOversizeDropped: {
        total: 9,
        byTopic: [
          { topic: 'orders.created', dropped: 2 },
          { topic: 'payments.settled', dropped: 7 },
          { topic: 'idle.topic', dropped: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'subscriber-oversize-dropped');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'subscriber oversize drops since start: 9 delivery(ies) skipped whole for exceeding a subscriber payload-size cap (subscriberMaxPayloadBytes) — the baseline advances over each skip, so these losses produce no sequence gap and stay invisible to sequence-gap detection: topic "payments.settled": 7 dropped; topic "orders.created": 2 dropped',
  );
  assert.equal(
    result.suggestion,
    'inspect the listed topics for subscribers whose subscriberMaxPayloadBytes cap is configured too small for the payloads being published and raise the cap if the skips are unintended; the counter is cumulative and does not auto-clear — and compare getStats().subscriberOversizeDropped',
  );
  for (const c of report.checks) {
    if (c.name !== 'subscriber-oversize-dropped') assert.equal(c.status, 'pass', c.name);
  }
});

test('detail truncates to the worst five topics', () => {
  const byTopic = Array.from({ length: 7 }, (_, i) => ({
    topic: `t${i}`,
    dropped: i + 1,
  }));
  const report = diagnoseBusHealth(
    baseInput({ subscriberOversizeDropped: { total: 28, byTopic } }),
  );
  const result = check(report, 'subscriber-oversize-dropped');
  assert.equal(result.status, 'warn');
  assert.ok(result.detail.includes('(showing 5 of 7 topic(s))'));
  assert.ok(result.detail.includes('topic "t6": 7 dropped'));
  assert.ok(result.detail.includes('topic "t2": 3 dropped'));
  assert.ok(!result.detail.includes('"t1"'));
  assert.ok(!result.detail.includes('"t0"'));
});

test('a single drop already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(
    baseInput({
      subscriberOversizeDropped: { total: 1, byTopic: [{ topic: 't', dropped: 1 }] },
    }),
  );
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'subscriber-oversize-dropped').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({
      subscriberOversizeDropped: {
        total: 1_000_000,
        byTopic: [{ topic: 't', dropped: 1_000_000 }],
      },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'subscriber-oversize-dropped').status, 'warn');
});

test('the check sits after sequence-gaps in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 40);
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

test('bus integration: an oversize skip counts into the doctor, counts only, no sequence gap', async () => {
  const bus = new EventBus();
  try {
    const received: number[] = [];
    bus.subscribe('t', (msg) => received.push(msg.seq), {
      subscriberMaxPayloadBytes: 64,
    });
    bus.publish('t', sizedPayload(32));
    await flush();
    assert.deepEqual(received, [1]);
    assert.equal(bus.getStats().subscriberOversizeDropped, 0);
    assert.equal(check(bus.exportBusHealth(), 'subscriber-oversize-dropped').status, 'pass');

    // Oversize for the cap: skipped whole, baseline advances over it.
    bus.publish('t', { data: 'hunter2-payload'.repeat(16) });
    bus.publish('t', sizedPayload(48));
    await flush();
    assert.deepEqual(received, [1, 3]);
    const stats = bus.getStats();
    assert.equal(stats.subscriberOversizeDropped, 1);
    const row = stats.topics.find((t) => t.topic === 't');
    assert.ok(row !== undefined);
    assert.equal(row.subscriberOversizeDropped, 1);
    // The blind spot EB-672 closes: no sequence gap is produced.
    assert.equal(stats.sequenceGaps, 0);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'subscriber-oversize-dropped');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^subscriber oversize drops since start: 1 /);
    assert.ok(result.detail.includes('topic "t": 1 dropped'));
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.subscriberOversizeDropped$/);
    // The sequence-gaps check stays green — it cannot see this loss.
    assert.equal(check(report, 'sequence-gaps').status, 'pass');
  } finally {
    await bus.close();
  }
});

test('bus integration: messages within the cap do not warn', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (msg) => received.push(msg.payload), {
      subscriberMaxPayloadBytes: 64,
    });
    bus.publish('t', sizedPayload(64));
    bus.publish('t', sizedPayload(32));
    await flush();
    assert.equal(received.length, 2);
    assert.equal(bus.getStats().subscriberOversizeDropped, 0);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'healthy');
    assert.equal(
      check(report, 'subscriber-oversize-dropped').detail,
      'no subscriber oversize drops: 0 delivery(ies) skipped for exceeding a subscriber payload-size cap since start',
    );
  } finally {
    await bus.close();
  }
});
