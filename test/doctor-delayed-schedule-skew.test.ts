/**
 * Doctor `delayed-schedule-skew` check (EB-720):
 * delayed-delivery schedule-skew sampling (EB-136) keeps
 * a rolling window of fan-out skew (`fanOutAt -
 * deliverAt`) in `getStats().delayedScheduleSkew`, with
 * the operator's own `alertThresholdMs` as the
 * per-sample alert bar, yet the doctor never graded the
 * distribution, so sweep lag (event-loop blocking or
 * sweep backlog) making delayed fan-out systematically
 * late — p99 persistently over the threshold — still
 * left `exportBusHealth()` healthy, silently so when no
 * `onScheduleSkew` callback is configured.
 * `missed-deadline` grades only the end state (deadline
 * passed, message lost) and `delayed-capacity-rejected`
 * only admission rejection — neither sees
 * timing-precision drift. Windowed grading: p99
 * strictly above the threshold warns, never fails, and
 * self-clears once skewed samples age out of the
 * rolling window; no samples (sampling disabled reads
 * zeroed) passes, and no configured threshold passes
 * ungraded — no doctor-invented default. Only p99 is
 * graded; `maxMs` is detail evidence. Read-only:
 * sampling, sweep and alert-callback semantics are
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

/** A manually-advanced clock handed to the bus via `EventBusOptions.now`. */
function controllableClock(startMs = 1_000) {
  const clock = { nowMs: startMs, now: () => clock.nowMs };
  return clock;
}

/** Yields until the bus's scheduled microtask flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

/**
 * Fans out one delayed schedule with a controlled skew:
 * schedules at the live clock, advances past its due
 * time by `skewMs`, then pokes the bus so the sweep
 * fans it out (same technique as
 * test/schedule-skew-revision.test.ts).
 */
async function fanOutWithSkew(
  bus: EventBus,
  clock: { nowMs: number },
  delayMs: number,
  skewMs: number,
): Promise<void> {
  bus.publishDelayed('t', `skew-${skewMs}`, { delayMs });
  clock.nowMs += delayMs + skewMs;
  bus.publish('t', 'poke');
  await flush();
}

test('an old snapshot without the field passes (absent means pre-EB-720)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'delayed-schedule-skew');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no delayed schedule skew: no summary in this snapshot (it predates EB-720; live stats always carry it, zeroed when scheduleSkew sampling is disabled)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero samples pass with exact detail (sampling disabled reads the same)', async () => {
  const report = diagnoseBusHealth(
    baseInput({
      delayedScheduleSkew: { samples: 0, p50Ms: 0, p99Ms: 0, maxMs: 0, alertThresholdMs: 50 },
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'delayed-schedule-skew');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no delayed schedule skew: no fan-out samples in the current window (scheduleSkew sampling disabled also reads zeroed and passes)',
  );
  assert.equal(result.suggestion, 'none');

  // A live bus that never enabled scheduleSkew passes via assemble,
  // even after a late fan-out (nothing is sampled).
  const clock = controllableClock();
  const bus = new EventBus({ now: clock.now });
  bus.subscribe('t', () => {});
  await fanOutWithSkew(bus, clock, 1000, 500);
  assert.equal(bus.getStats().delayedScheduleSkew.samples, 0);
  assert.equal(check(bus.exportBusHealth(), 'delayed-schedule-skew').status, 'pass');
});

test('no configured alertThresholdMs passes ungraded, however large p99 (no invented threshold)', () => {
  const report = diagnoseBusHealth(
    baseInput({
      delayedScheduleSkew: { samples: 40, p50Ms: 900, p99Ms: 5000, maxMs: 8000 },
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'delayed-schedule-skew');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'delayed schedule skew not graded: p50 900ms, p99 5000ms, max 8000ms over 40 sample(s), but no alertThresholdMs is configured, so there is no operator threshold to grade p99 against — no default threshold is invented',
  );
  assert.equal(result.suggestion, 'none');
});

test('p99 exactly at the threshold passes (strictly above warns)', () => {
  const report = diagnoseBusHealth(
    baseInput({
      delayedScheduleSkew: { samples: 10, p50Ms: 20, p99Ms: 50, maxMs: 50, alertThresholdMs: 50 },
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'delayed-schedule-skew');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'delayed schedule skew within threshold: p50 20ms, p99 50ms, max 50ms over 10 sample(s), p99 at or below alertThresholdMs 50ms',
  );
  assert.equal(result.suggestion, 'none');
});

test('p99 above the threshold warns degraded with exact detail and suggestion; huge skew still only warns', () => {
  const report = diagnoseBusHealth(
    baseInput({
      delayedScheduleSkew: {
        samples: 120,
        p50Ms: 80,
        p99Ms: 640.5,
        maxMs: 900,
        alertThresholdMs: 100,
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'delayed-schedule-skew');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'delayed schedule skew p99 over threshold: p50 80ms, p99 640.5ms, max 900ms over 120 sample(s), p99 above alertThresholdMs 100ms — delayed messages are fanning out systematically later than deliverAt, so sweep lag (event-loop blocking or sweep backlog) may be eroding timer fidelity; distinct from missed-deadline (deadline passed, message lost) and delayed-capacity-rejected (admission rejection); windowed grading, not cumulative — it self-clears once skewed samples age out of the rolling window',
  );
  assert.equal(
    result.suggestion,
    'investigate event-loop blocking or sweep backlog delaying the delayed-delivery sweep, or review whether alertThresholdMs still matches the sweep period via setScheduleSkew; confirm via getStats().delayedScheduleSkew that p99 returns to at or below alertThresholdMs as skewed samples leave the window',
  );
  for (const c of report.checks) {
    if (c.name !== 'delayed-schedule-skew') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(
    baseInput({
      delayedScheduleSkew: {
        samples: 100_000,
        p50Ms: 60_000,
        p99Ms: 120_000,
        maxMs: 300_000,
        alertThresholdMs: 1,
      },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'delayed-schedule-skew').status, 'warn');
});

test('a real bus with lagged fan-out degrades via assemble', async () => {
  const clock = controllableClock();
  const bus = new EventBus({
    now: clock.now,
    scheduleSkew: { windowSize: 4, alertThresholdMs: 50 },
  });
  bus.subscribe('t', () => {});
  // One fan-out 500ms past deliverAt: p99 500 > threshold 50.
  await fanOutWithSkew(bus, clock, 1000, 500);

  const summary = bus.getStats().delayedScheduleSkew;
  assert.equal(summary.samples, 1);
  assert.equal(summary.p99Ms, 500);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'delayed-schedule-skew');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^delayed schedule skew p99 over threshold: p50 500ms, p99 500ms, max 500ms over 1 sample\(s\), p99 above alertThresholdMs 50ms/,
  );
});

test('skewed samples evicted from the rolling window self-clear back to pass', async () => {
  const clock = controllableClock();
  const bus = new EventBus({
    now: clock.now,
    scheduleSkew: { windowSize: 4, alertThresholdMs: 50 },
  });
  bus.subscribe('t', () => {});
  await fanOutWithSkew(bus, clock, 1000, 500);
  assert.equal(check(bus.exportBusHealth(), 'delayed-schedule-skew').status, 'warn');
  // Four on-time fan-outs fill the window and evict the
  // skewed sample; the windowed check self-clears.
  for (let i = 0; i < 4; i++) await fanOutWithSkew(bus, clock, 1000, 0);
  const summary = bus.getStats().delayedScheduleSkew;
  assert.equal(summary.samples, 4);
  assert.equal(summary.p99Ms, 0);
  const report = bus.exportBusHealth();
  assert.equal(check(report, 'delayed-schedule-skew').status, 'pass');
  assert.equal(report.status, 'healthy');
});

test('raising alertThresholdMs via setScheduleSkew returns the same window to pass (live threshold)', async () => {
  const clock = controllableClock();
  const bus = new EventBus({
    now: clock.now,
    scheduleSkew: { windowSize: 4, alertThresholdMs: 50 },
  });
  bus.subscribe('t', () => {});
  await fanOutWithSkew(bus, clock, 1000, 500);
  assert.equal(check(bus.exportBusHealth(), 'delayed-schedule-skew').status, 'warn');
  // Same samples, higher live threshold: assemble reads the
  // revised alertThresholdMs, so the check passes at once.
  bus.setScheduleSkew({ alertThresholdMs: 1000 });
  const report = bus.exportBusHealth();
  const result = check(report, 'delayed-schedule-skew');
  assert.equal(result.status, 'pass');
  assert.match(result.detail, /p99 at or below alertThresholdMs 1000ms$/);
  assert.equal(report.status, 'healthy');
});

test('the check sits after slow-admission, before state-store-evicted-keys, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 76);
  assert.equal(names.indexOf('delayed-schedule-skew'), names.indexOf('slow-admission') + 1);
  assert.equal(names[names.indexOf('delayed-schedule-skew') + 1], 'state-store-evicted-keys');
  assert.equal(names[names.length - 1], 'replay-throttled-subscribers');
});
