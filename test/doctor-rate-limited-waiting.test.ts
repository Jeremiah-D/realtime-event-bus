/**
 * Doctor `rate-limited-waiting` check (EB-724):
 * per-subscriber sliding-window rate-limit backlog is
 * counted live in `getStats().rateLimitedWaiting`
 * (only messages held back for lack of window budget
 * — shaping or health-probe backlog does not count),
 * yet the doctor never graded it, so delivery
 * actively being paced by the window still left the
 * health report healthy. `throttled-messages`
 * (EB-703) grades only the cumulative adaptive
 * publish-side shed total and does not auto-clear;
 * here nothing is shed, the messages wait. Live
 * grading: any row with waiting > 0 warns, never
 * fails, and self-clears as the window slides.
 * Empty/all-zero passes; absent passes (old
 * snapshot). Read-only: rate-limit window semantics
 * are unchanged.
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

/** Injectable clock so window slides are deterministic. */
function makeClock(startMs = 0) {
  let nowMs = startMs;
  return {
    now: () => nowMs,
    advance: (ms: number) => {
      nowMs += ms;
    },
  };
}

/** Yields until the bus's scheduled microtask flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

test('an absent field passes (pre-EB-724 snapshot)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'rate-limited-waiting');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no rate-limited waiting: no rate-limited-waiting rows in this snapshot (the snapshot predates EB-724)',
  );
  assert.equal(result.suggestion, 'none');
});

test('empty and all-zero rows pass with exact detail, including via assemble on a live bus', async () => {
  const empty = diagnoseBusHealth(baseInput({ rateLimitedWaiting: [] }));
  assert.equal(empty.status, 'healthy');
  const emptyResult = check(empty, 'rate-limited-waiting');
  assert.equal(emptyResult.status, 'pass');
  assert.equal(
    emptyResult.detail,
    'no rate-limited waiting: 0 message(s) held back by the sliding-window rate limit across 0 rate-limited subscriber(s)',
  );
  assert.equal(emptyResult.suggestion, 'none');

  const zeroed = diagnoseBusHealth(
    baseInput({
      rateLimitedWaiting: [
        { subscriberId: 'sub-a', pattern: 'orders', waiting: 0 },
        { subscriberId: 'sub-b', pattern: 'billing', waiting: 0 },
      ],
    }),
  );
  assert.equal(zeroed.status, 'healthy');
  const zeroedResult = check(zeroed, 'rate-limited-waiting');
  assert.equal(zeroedResult.status, 'pass');
  assert.equal(
    zeroedResult.detail,
    'no rate-limited waiting: 0 message(s) held back by the sliding-window rate limit across 2 rate-limited subscriber(s)',
  );

  const bus = new EventBus();
  const sub = bus.subscribe('orders', () => {}, {
    rateLimit: { maxMessages: 10, perWindowMs: 1000 },
  });
  bus.publish('orders', 'm1');
  await flush();
  assert.deepEqual(bus.getStats().rateLimitedWaiting, [
    { subscriberId: sub.id, pattern: 'orders', waiting: 0 },
  ]);
  const live = check(bus.exportBusHealth(), 'rate-limited-waiting');
  assert.equal(live.status, 'pass');
  assert.equal(
    live.detail,
    'no rate-limited waiting: 0 message(s) held back by the sliding-window rate limit across 1 rate-limited subscriber(s)',
  );
  sub.unsubscribe();
});

test('backlogged rows warn degraded listing only the waiting rows with the total; huge backlogs still only warn', () => {
  const report = diagnoseBusHealth(
    baseInput({
      rateLimitedWaiting: [
        { subscriberId: 'sub-a', pattern: 'orders', waiting: 2 },
        { subscriberId: 'sub-b', pattern: 'billing', waiting: 0 },
        { subscriberId: 'sub-c', pattern: 'audit.*', waiting: 3 },
      ],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'rate-limited-waiting');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '5 rate-limited message(s) waiting across 2 subscriber(s): sub-a (pattern "orders"): 2 waiting; sub-c (pattern "audit.*"): 3 waiting; delivery is being paced by the sliding-window rate limit right now — these messages are held back for lack of window budget (shaping or health-probe backlog is not counted here), so their latency accrues until the window slides; distinct from throttled-messages, which grades the cumulative adaptive publish-side shed total and does not auto-clear — nothing is shed here, and this check is live, not cumulative, and self-clears as the window slides, the held messages deliver, and waiting returns to 0',
  );
  assert.equal(
    result.suggestion,
    'raise the rate limit via setRateLimit (maxMessages/perWindowMs) if the pacing is unintended, or reduce the publish rate / investigate the burst feeding the backlogged subscription(s); confirm via getStats().rateLimitedWaiting that waiting returns to 0 as the window slides',
  );
  assert.ok(!result.detail.includes('sub-b'), 'zero-waiting rows are not listed');
  for (const c of report.checks) {
    if (c.name !== 'rate-limited-waiting') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(
    baseInput({
      rateLimitedWaiting: [{ subscriberId: 'sub-a', pattern: 'orders', waiting: 5_000_000 }],
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'rate-limited-waiting').status, 'warn');
});

test('a real rate-limit backlog degrades via assemble, while throttled-messages stays pass (nothing shed)', async () => {
  const clock = makeClock();
  const bus = new EventBus({ now: clock.now });
  const received: unknown[] = [];
  const sub = bus.subscribe('orders', (msg) => received.push(msg.payload), {
    rateLimit: { maxMessages: 3, perWindowMs: 1000 },
  });
  for (let i = 0; i < 5; i++) bus.publish('orders', i);
  await flush();
  assert.deepEqual(received, [0, 1, 2]);
  assert.deepEqual(bus.getStats().rateLimitedWaiting, [
    { subscriberId: sub.id, pattern: 'orders', waiting: 2 },
  ]);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'rate-limited-waiting');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    new RegExp(`^2 rate-limited message\\(s\\) waiting across 1 subscriber\\(s\\): ${sub.id} \\(pattern "orders"\\): 2 waiting;`),
  );
  // The messages wait, they are not shed: the cumulative
  // throttled-messages check has nothing to grade.
  assert.equal(check(report, 'throttled-messages').status, 'pass');
  sub.unsubscribe();
});

test('the warning self-clears once the window slides and the held messages deliver', async () => {
  const clock = makeClock();
  const bus = new EventBus({ now: clock.now });
  const received: unknown[] = [];
  const sub = bus.subscribe('orders', (msg) => received.push(msg.payload), {
    rateLimit: { maxMessages: 3, perWindowMs: 1000 },
  });
  for (let i = 0; i < 5; i++) bus.publish('orders', i);
  await flush();
  assert.equal(check(bus.exportBusHealth(), 'rate-limited-waiting').status, 'warn');

  clock.advance(1001); // the three deliveries at t=0 slide out of the window
  bus.publish('orders', 'kick'); // also triggers a flush
  await flush();
  assert.deepEqual(received, [0, 1, 2, 3, 4, 'kick']);
  assert.deepEqual(bus.getStats().rateLimitedWaiting, [
    { subscriberId: sub.id, pattern: 'orders', waiting: 0 },
  ]);
  const result = check(bus.exportBusHealth(), 'rate-limited-waiting');
  assert.equal(result.status, 'pass');
  assert.match(result.detail, /^no rate-limited waiting: 0 message\(s\)/);
  sub.unsubscribe();
});

test('multiple simultaneously backlogged subscribers still only warn, never fail', async () => {
  const clock = makeClock();
  const bus = new EventBus({ now: clock.now });
  const subs = [0, 1].map(() =>
    bus.subscribe('orders', () => {}, { rateLimit: { maxMessages: 1, perWindowMs: 60_000 } }),
  );
  bus.publish('orders', 'm1');
  bus.publish('orders', 'm2');
  bus.publish('orders', 'm3');
  await flush();
  assert.deepEqual(
    bus.getStats().rateLimitedWaiting.map((r) => r.waiting),
    [2, 2],
  );
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'rate-limited-waiting');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^4 rate-limited message\(s\) waiting across 2 subscriber\(s\):/);
  for (const sub of subs) sub.unsubscribe();
});

test('the check sits after blocked-subscribers, before stream-join-key-errors, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 82);
  assert.equal(
    names.indexOf('rate-limited-waiting'),
    names.indexOf('blocked-subscribers') + 1,
  );
  assert.equal(names.indexOf('rate-limited-waiting'), names.indexOf('stream-join-key-errors') - 1);
  assert.equal(names[names.length - 1], 'stream-join-emit-errors');
});
