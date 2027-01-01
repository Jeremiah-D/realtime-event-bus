/**
 * Doctor `inflight-saturation` check (EB-715): the opt-in
 * `maxInflight` cap (`SubscribeOptions.maxInflight`, EB-67) on
 * simultaneously unsettled handler invocations stops drain
 * taking new messages once `inFlight` reaches the cap —
 * further messages stay queued in FIFO order, never dropped,
 * until a handler settles. `getStats().inFlightUsage` already
 * carried the per-subscriber usage, yet the doctor never
 * graded saturation, so a subscriber wedged at its cap behind
 * slow handlers left `exportBusHealth()` healthy while its
 * backlog only grew. Live family: any saturated subscriber
 * warns, never fails, and self-clears once handlers settle
 * and slots free; rows below their cap are not graded, and
 * neither is `deliveryConcurrency` saturation (execution
 * concurrency, EB-159, with an always-present row per
 * subscriber). Rows carry id / pattern / cap / unsettled
 * count only (at most five listed) — never payloads.
 * Read-only: maxInflight take/settle semantics are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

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

/** A subscriber whose handlers block until released, capped by maxInflight. */
function blockingSubscriber(bus: EventBus, pattern: string, maxInflight: number) {
  const releases: Array<() => void> = [];
  const seen: number[] = [];
  const sub = bus.subscribe(
    pattern,
    (msg) => {
      seen.push(msg.payload as number);
      return new Promise<void>((resolve) => {
        releases.push(resolve);
      });
    },
    { maxInflight },
  );
  return { sub, releases, seen };
}

test('an old snapshot without the field passes (absent means pre-EB-715)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'inflight-saturation');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no inflight saturation: no rows in this snapshot (it predates EB-715; live stats always carry them, empty when no maxInflight subscriber is at its cap)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero saturated rows pass with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ inflightSaturation: { count: 0, rows: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'inflight-saturation');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no inflight saturation: no maxInflight subscriber is at its cap (rows below their cap are not graded here, and deliveryConcurrency execution-concurrency rows are not graded here either)',
  );
  assert.equal(result.suggestion, 'none');
});

test('a live subscriber below its cap is not counted', async () => {
  const bus = new EventBus();
  const { sub, releases } = blockingSubscriber(bus, 't', 3);
  bus.publish('t', 1);
  await flush();
  assert.deepEqual(bus.getStats().inFlightUsage, [
    { subscriberId: sub.id, pattern: 't', maxInflight: 3, inFlight: 1 },
  ]);
  const report = bus.exportBusHealth();
  assert.equal(check(report, 'inflight-saturation').status, 'pass');
  assert.equal(report.status, 'healthy');
  for (const release of releases.splice(0)) release();
  await flush();
  sub.unsubscribe();
});

test('saturated rows warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({
      inflightSaturation: {
        count: 2,
        rows: [
          { subscriberId: 'sub-1', pattern: 'orders.*', maxInflight: 2, inFlight: 2 },
          { subscriberId: 'sub-2', pattern: 'ticks', maxInflight: 1, inFlight: 1 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'inflight-saturation');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '2 subscriber(s) are at their maxInflight cap \u2014 unsettled handler invocations have reached the cap, so drain has stopped taking new messages for each and further messages stay queued in FIFO order, not dropped, until a handler settles and a slot frees; this grades maxInflight unsettled-invocation saturation only, distinct from deliveryConcurrency (execution concurrency, whose always-present rows are not graded here): subscriber "sub-1" pattern "orders.*" inFlight 2 of maxInflight 2; subscriber "sub-2" pattern "ticks" inFlight 1 of maxInflight 1',
  );
  assert.equal(
    result.suggestion,
    'raise maxInflight via setMaxInflight for the saturated subscriber(s) if they can absorb more unsettled invocations, or fix or speed up the slow handler(s) holding the slots (including ack/nack latency on reliable subscriptions); confirm via getStats().inFlightUsage that inFlight has dropped below maxInflight as handlers settle',
  );
  for (const c of report.checks) {
    if (c.name !== 'inflight-saturation') {
      assert.equal(c.status, 'pass', c.name);
    }
  }
});

test('a slow handler filling maxInflight on a live bus degrades via assemble', async () => {
  const bus = new EventBus();
  const { sub, releases, seen } = blockingSubscriber(bus, 't', 2);
  for (let n = 1; n <= 4; n += 1) bus.publish('t', n);
  await flush();
  // Cap full: only two invocations opened, the rest stay queued.
  assert.deepEqual(seen, [1, 2]);
  assert.deepEqual(bus.getStats().inFlightUsage, [
    { subscriberId: sub.id, pattern: 't', maxInflight: 2, inFlight: 2 },
  ]);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'inflight-saturation');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    new RegExp(`subscriber "${sub.id}" pattern "t" inFlight 2 of maxInflight 2`),
  );
  assert.match(result.detail, /stay queued in FIFO order, not dropped/);
  for (const release of releases.splice(0)) release();
  await flush();
  for (const release of releases.splice(0)) release();
  await flush();
  sub.unsubscribe();
});

test('saturation self-clears to pass once handlers settle', async () => {
  const bus = new EventBus();
  const { sub, releases, seen } = blockingSubscriber(bus, 't', 1);
  bus.publish('t', 1);
  bus.publish('t', 2);
  await flush();
  assert.equal(check(bus.exportBusHealth(), 'inflight-saturation').status, 'warn');

  // Live grading: settling frees the slot, the queued message
  // is taken, and once it too settles nothing is saturated.
  releases[0]();
  await flush();
  assert.deepEqual(seen, [1, 2]);
  releases[1]();
  await flush();
  assert.equal(bus.getStats().inFlightUsage[0].inFlight, 0);
  const report = bus.exportBusHealth();
  assert.equal(check(report, 'inflight-saturation').status, 'pass');
  assert.equal(report.status, 'healthy');
  sub.unsubscribe();
});

test('only the saturated rows are listed when others sit below their cap', () => {
  const report = diagnoseBusHealth(
    baseInput({
      inflightSaturation: {
        count: 1,
        rows: [
          { subscriberId: 'calm', pattern: 'calm', maxInflight: 4, inFlight: 1 },
          { subscriberId: 'hot', pattern: 'hot', maxInflight: 2, inFlight: 2 },
          { subscriberId: 'idle', pattern: 'idle', maxInflight: 1, inFlight: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'inflight-saturation');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^1 subscriber\(s\) are at their maxInflight cap/);
  assert.match(result.detail, /subscriber "hot" pattern "hot" inFlight 2 of maxInflight 2/);
  assert.doesNotMatch(result.detail, /calm/);
  assert.doesNotMatch(result.detail, /idle/);
});

test('more than five saturated rows list five and count the rest; still only warn', () => {
  const rows = Array.from({ length: 8 }, (_, i) => ({
    subscriberId: `sub-${i + 1}`,
    pattern: `topic.${i + 1}`,
    maxInflight: 1,
    inFlight: 1,
  }));
  const report = diagnoseBusHealth(
    baseInput({ inflightSaturation: { count: rows.length, rows } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'inflight-saturation');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^8 subscriber\(s\) are at their maxInflight cap/);
  assert.match(result.detail, /subscriber "sub-5" pattern "topic\.5" inFlight 1 of maxInflight 1/);
  assert.doesNotMatch(result.detail, /sub-6/);
  assert.match(result.detail, /; and 3 more$/);
});

test('the check sits after lag-forecast-alerts, before topic-subscriber-limit-saturation (EB-716), in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 82);
  assert.equal(names.indexOf('inflight-saturation'), names.indexOf('lag-forecast-alerts') + 1);
  assert.equal(
    names.indexOf('topic-subscriber-limit-saturation'),
    names.indexOf('inflight-saturation') + 1,
  );
});
