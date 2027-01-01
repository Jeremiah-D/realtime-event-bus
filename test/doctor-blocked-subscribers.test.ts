/**
 * Doctor `blocked-subscribers` check (EB-723):
 * subscribers currently refusing new arrivals under
 * the 'block' backpressure tier (EB-83) are counted
 * live in `getStats().blockedSubscribers`, yet the
 * doctor never graded it. `subscriber-queue-dropped`
 * (EB-696) grades only the cumulative dropped/blocked
 * totals and does not auto-clear, so it cannot
 * distinguish "refusing arrivals right now" from
 * "refused some in the past" — a drained queue and a
 * still-saturated one look the same while new
 * arrivals are being turned away. Live grading: any
 * currently blocked subscriber warns, never fails,
 * and self-clears once the queue drains below its
 * high-water mark and the count returns to zero.
 * Absent passes (old snapshot). Read-only:
 * backpressure block semantics are unchanged.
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

/** Yields until the bus's scheduled microtask flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

test('an absent summary passes (pre-EB-723 snapshot)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'blocked-subscribers');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no blocked subscribers: no blocked-subscriber summary in this snapshot (the snapshot predates EB-723)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero blocked subscribers pass with exact detail, including via assemble on a live bus', () => {
  const report = diagnoseBusHealth(baseInput({ blockedSubscribers: { count: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'blocked-subscribers');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    "no blocked subscribers: 0 subscriber(s) currently refusing new arrivals under the 'block' backpressure tier",
  );
  assert.equal(result.suggestion, 'none');

  const bus = new EventBus();
  bus.publish('t', 'v1');
  assert.equal(bus.getStats().blockedSubscribers, 0);
  assert.equal(check(bus.exportBusHealth(), 'blocked-subscribers').status, 'pass');
});

test('blocked subscribers warn degraded with exact detail and suggestion; huge counts still only warn', () => {
  const report = diagnoseBusHealth(baseInput({ blockedSubscribers: { count: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'blocked-subscribers');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    "3 blocked subscriber(s): saturated subscriber queue(s) are currently refusing new arrivals under the 'block' backpressure tier to preserve their backlog, so new messages for those subscription(s) are being turned away right now; distinct from subscriber-queue-dropped, which grades the cumulative dropped/blocked totals and does not auto-clear — this check is live, not cumulative, and self-clears once the queue(s) drain below their high-water mark and the count returns to 0",
  );
  assert.equal(
    result.suggestion,
    'find the slow consumer(s) behind the saturated queues and raise queueSize or queueMaxBytes (or revisit the backpressure tier) if the refusals are unintended; confirm via getStats().blockedSubscribers that the count returns to 0 as the queues drain',
  );
  for (const c of report.checks) {
    if (c.name !== 'blocked-subscribers') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(baseInput({ blockedSubscribers: { count: 5_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'blocked-subscribers').status, 'warn');
});

test('a real saturated block-tier subscriber degrades via assemble, without leaking the topic pattern', () => {
  const bus = new EventBus();
  const received: unknown[] = [];
  const sub = bus.subscribe('secret-topic-xyz', (msg) => received.push(msg.payload), {
    queueSize: 2,
  });
  bus.publish('secret-topic-xyz', 'm1');
  bus.publish('secret-topic-xyz', 'm2');
  bus.publish('secret-topic-xyz', 'm3'); // sheds 'm1', saturates -> blocked
  assert.equal(bus.getStats().blockedSubscribers, 1);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'blocked-subscribers');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^1 blocked subscriber\(s\):/);
  assert.ok(!result.detail.includes('secret-topic-xyz'), 'detail must not carry the pattern');
  assert.ok(!result.suggestion.includes('secret-topic-xyz'), 'suggestion must not carry the pattern');
  sub.unsubscribe();
});

test('the warning self-clears once the queue drains, while the cumulative queue-dropped check stays warn', async () => {
  const bus = new EventBus();
  const received: unknown[] = [];
  const sub = bus.subscribe('t', (msg) => received.push(msg.payload), { queueSize: 2 });
  bus.publish('t', 'm1');
  bus.publish('t', 'm2');
  bus.publish('t', 'm3'); // sheds 'm1', saturates -> blocked
  assert.equal(bus.publish('t', 'm4'), 0); // refused while blocked
  assert.equal(check(bus.exportBusHealth(), 'blocked-subscribers').status, 'warn');

  await flush(); // drain recedes below the high-water mark -> unblocked
  assert.deepEqual(received, ['m2', 'm3']);
  assert.equal(bus.getStats().blockedSubscribers, 0);
  const report = bus.exportBusHealth();
  const result = check(report, 'blocked-subscribers');
  assert.equal(result.status, 'pass');
  assert.match(result.detail, /^no blocked subscribers: 0 subscriber\(s\)/);
  // The cumulative shed/refusal total does not auto-clear:
  // that is exactly the distinction this live check adds.
  assert.equal(check(report, 'subscriber-queue-dropped').status, 'warn');
  sub.unsubscribe();
});

test('multiple simultaneously blocked subscribers still only warn, never fail', () => {
  const bus = new EventBus();
  const subs = [0, 1].map(() => bus.subscribe('t', () => {}, { queueSize: 2 }));
  bus.publish('t', 'm1');
  bus.publish('t', 'm2');
  bus.publish('t', 'm3'); // saturates both -> both blocked
  assert.equal(bus.getStats().blockedSubscribers, 2);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'blocked-subscribers');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^2 blocked subscriber\(s\):/);
  for (const sub of subs) sub.unsubscribe();
});

test('the check sits after replay-throttled-subscribers, before rate-limited-waiting, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 82);
  assert.equal(
    names.indexOf('blocked-subscribers'),
    names.indexOf('replay-throttled-subscribers') + 1,
  );
  assert.equal(names[names.indexOf('blocked-subscribers') + 1], 'rate-limited-waiting');
  assert.equal(names[names.length - 1], 'stream-join-emit-errors');
});
