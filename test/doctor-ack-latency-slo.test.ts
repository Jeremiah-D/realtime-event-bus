/**
 * Doctor `ack-latency-slo` check (EB-717): opt-in end-to-end
 * ack-latency sampling (`SubscribeOptions.ackLatency` /
 * `ackSloMs`, EB-40) measures the accepted→ack round trip
 * per reliable subscriber; `getStats().ackLatency` already
 * carried samples / withinSlo / sloAttainment / p99Ms per
 * window, yet the doctor never graded attainment, so a
 * consumer chronically acking past its SLO left
 * `exportBusHealth()` healthy. Window grading: any window
 * holding over-SLO samples warns, never fails, and
 * self-clears once those samples age out of the rolling
 * window; empty windows and full-attainment rows are not
 * graded. Distinct from `slo-misses` (handler processing
 * p99 excursions) and ack timeouts (deliveries never acked
 * within their ack window — these did ack, just late).
 * Rows carry id / pattern / counts / attainment / p99 only
 * (at most five listed) — never payloads. Read-only:
 * sampling, window and SLO semantics are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, type Delivery } from '../src/bus.ts';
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

/** A reliable ackLatency subscription on a manually-advanced clock. */
function trackedBus(opts: { windowSize?: number; ackSloMs: number }) {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now });
  const seen: Array<Delivery<unknown>> = [];
  const sub = bus.subscribeReliable(
    't',
    (d) => {
      seen.push(d as Delivery<unknown>);
    },
    {
      ackLatency: opts.windowSize === undefined ? true : { windowSize: opts.windowSize },
      ackSloMs: opts.ackSloMs,
    },
  );
  return { clock, bus, seen, sub };
}

/** Publishes one message, delivers it, then acks it `latencyMs` later. */
async function sampleOne(
  ctx: ReturnType<typeof trackedBus>,
  latencyMs: number,
): Promise<void> {
  ctx.bus.publish('t', ctx.seen.length);
  await flush();
  const delivery = ctx.seen[ctx.seen.length - 1];
  ctx.clock.nowMs += latencyMs;
  delivery.ack();
}

test('an old snapshot without the field passes (absent means pre-EB-717)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'ack-latency-slo');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no ack-latency SLO misses: no rows in this snapshot (it predates EB-717; live stats always carry them, empty when no ackLatency subscriber window holds an over-SLO sample)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero over-SLO rows pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ ackLatencySlo: { count: 0, rows: [] } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'ack-latency-slo');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no ack-latency SLO misses: every ackLatency subscriber window is fully within its ackSloMs (empty windows and full-attainment rows are not graded here, and handler processing p99 excursions are graded by slo-misses)',
  );
  assert.equal(result.suggestion, 'none');
});

test('empty-window and full-attainment rows are not counted', () => {
  const report = diagnoseBusHealth(
    baseInput({
      ackLatencySlo: {
        count: 2,
        rows: [
          {
            subscriberId: 'idle',
            pattern: 't',
            samples: 0,
            withinSlo: 0,
            sloAttainment: 0,
            p99Ms: 0,
          },
          {
            subscriberId: 'fast',
            pattern: 't',
            samples: 4,
            withinSlo: 4,
            sloAttainment: 1,
            p99Ms: 40,
          },
        ],
      },
    }),
  );
  assert.equal(report.status, 'healthy');
  assert.equal(check(report, 'ack-latency-slo').status, 'pass');
});

test('over-SLO rows warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({
      ackLatencySlo: {
        count: 1,
        rows: [
          {
            subscriberId: 'slow-1',
            pattern: 'orders.*',
            samples: 5,
            withinSlo: 3,
            sloAttainment: 0.6,
            p99Ms: 250,
          },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ack-latency-slo');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '1 subscriber(s) have over-SLO ack-latency samples in their current window — end-to-end accepted→ack latency exceeded each subscriber\'s ackSloMs for some sampled deliveries, so windowed SLO attainment has dropped below 100% across queue wait, handler and downstream before ack(); this grades windowed ack-latency attainment only, distinct from slo-misses (handler processing p99 excursions) and ack timeouts (deliveries never acked within their ack window — these did ack, just late), and it self-clears once over-SLO samples age out of the rolling window: subscriber "slow-1" pattern "orders.*" 2 of 5 samples over SLO (attainment 60%, p99 250ms)',
  );
  assert.equal(
    result.suggestion,
    'inspect the slow consumer end to end for the listed subscriber(s) — queue wait vs handler time vs downstream calls before ack() — or review whether ackSloMs still matches the consumer speed via setAckLatency; confirm via getStats().ackLatency that sloAttainment returns to 1 as over-SLO samples leave the window',
  );
  for (const c of report.checks) {
    if (c.name !== 'ack-latency-slo') {
      assert.equal(c.status, 'pass', c.name);
    }
  }
});

test('acking past ackSloMs on a live bus degrades via assemble', async () => {
  const ctx = trackedBus({ ackSloMs: 100 });
  await sampleOne(ctx, 250);
  const rows = ctx.bus.getStats().ackLatency;
  assert.equal(rows.length, 1);
  assert.equal(rows[0].samples, 1);
  assert.equal(rows[0].withinSlo, 0);
  assert.equal(rows[0].sloAttainment, 0);
  const report = ctx.bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ack-latency-slo');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /1 of 1 samples over SLO \(attainment 0%, p99 250ms\)/);
  ctx.sub.unsubscribe();
});

test('the warning self-clears once over-SLO samples age out of the window', async () => {
  const ctx = trackedBus({ windowSize: 2, ackSloMs: 100 });
  await sampleOne(ctx, 250);
  assert.equal(check(ctx.bus.exportBusHealth(), 'ack-latency-slo').status, 'warn');
  await sampleOne(ctx, 10);
  await sampleOne(ctx, 10);
  const report = ctx.bus.exportBusHealth();
  assert.equal(check(report, 'ack-latency-slo').status, 'pass');
  assert.equal(report.status, 'healthy');
  ctx.sub.unsubscribe();
});

test('only subscribers below full attainment are listed', () => {
  const report = diagnoseBusHealth(
    baseInput({
      ackLatencySlo: {
        count: 1,
        rows: [
          {
            subscriberId: 'calm',
            pattern: 't',
            samples: 3,
            withinSlo: 3,
            sloAttainment: 1,
            p99Ms: 30,
          },
          {
            subscriberId: 'hot',
            pattern: 't',
            samples: 4,
            withinSlo: 3,
            sloAttainment: 0.75,
            p99Ms: 180,
          },
          {
            subscriberId: 'idle',
            pattern: 't',
            samples: 0,
            withinSlo: 0,
            sloAttainment: 0,
            p99Ms: 0,
          },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ack-latency-slo');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^1 subscriber\(s\) have over-SLO/);
  assert.match(result.detail, /subscriber "hot" pattern "t" 1 of 4 samples over SLO/);
  assert.doesNotMatch(result.detail, /calm/);
  assert.doesNotMatch(result.detail, /idle/);
});

test('more than five over-SLO subscribers list five and count the rest; still only warn', () => {
  const rows = Array.from({ length: 8 }, (_, i) => ({
    subscriberId: `sub-${i + 1}`,
    pattern: 't',
    samples: 2,
    withinSlo: 1,
    sloAttainment: 0.5,
    p99Ms: 200,
  }));
  const report = diagnoseBusHealth(
    baseInput({ ackLatencySlo: { count: rows.length, rows } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ack-latency-slo');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^8 subscriber\(s\) have over-SLO/);
  assert.match(result.detail, /subscriber "sub-5"/);
  assert.doesNotMatch(result.detail, /sub-6/);
  assert.match(result.detail, /; and 3 more$/);
});

test('the check sits after topic-subscriber-limit-saturation, before ack-timeouts (EB-718), in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 83);
  assert.equal(
    names.indexOf('ack-latency-slo'),
    names.indexOf('topic-subscriber-limit-saturation') + 1,
  );
  assert.equal(names.indexOf('ack-timeouts'), names.indexOf('ack-latency-slo') + 1);
});
