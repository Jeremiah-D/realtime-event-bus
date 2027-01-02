/**
 * Doctor `slow-admission` check (EB-719): per-topic
 * publish-admission latency sampling counts, in
 * `getStats().publishLatency`, the samples in each topic's
 * rolling window at or above `slowAdmissionThresholdMs`
 * (`slowCount`), yet the doctor never graded them, so a
 * topic whose admission gate (schema validation, ACL,
 * admission webhook) had gone chronically slow — publish
 * p99 persistently over the threshold — still left
 * `exportBusHealth()` healthy. `slow-handler-invocations`
 * grades only handler synchronous blocking and
 * `slo-misses` only handler processing p99 — neither sees
 * the admission segment. Windowed grading: any slow total
 * above zero warns, never fails, and self-clears once
 * slow samples age out of the rolling window; sampling
 * disabled reads empty and passes, with no
 * doctor-invented default threshold. Sourced from the
 * full `publishLatency` rows, not the top-5
 * `slowAdmissionTopics` ranking. Rows carry topic /
 * counts / p99 only (at most five listed) — never
 * payloads. Read-only: admission sampling, window and
 * threshold semantics are unchanged.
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

/**
 * Arms a schema validator that consumes `advanceMs` of bus-clock time
 * per publish, so each publish's total admission span is exactly
 * `advanceMs`. `advances` may be a per-publish sequence; once
 * exhausted it repeats the last value (same technique as
 * test/admission-latency-revision.test.ts).
 */
function armClockBurningValidator(
  bus: EventBus,
  clock: { nowMs: number },
  advances: number[],
): void {
  let i = 0;
  bus.setTopicSchema('t', () => {
    clock.nowMs += advances[Math.min(i, advances.length - 1)];
    i += 1;
    return true;
  });
}

test('an old snapshot without the field passes (absent means pre-EB-719)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'slow-admission');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no slow publish admissions: no rows in this snapshot (it predates EB-719; live stats always carry them, empty when publishLatency sampling is disabled or no topic has slow samples in its current window)',
  );
  assert.equal(result.suggestion, 'none');
});

test('empty rows pass with exact detail (sampling disabled reads the same)', () => {
  const report = diagnoseBusHealth(baseInput({ slowAdmission: { totalSlow: 0, rows: [] } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'slow-admission');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no slow publish admissions: no topic has admission samples at or above slowAdmissionThresholdMs in its current publishLatency window (sampling disabled also reads empty and passes — no default threshold is invented)',
  );
  assert.equal(result.suggestion, 'none');

  // A live bus that never enabled publishLatency passes via assemble.
  const bus = new EventBus();
  bus.subscribe('t', () => {});
  bus.publish('t', 1);
  assert.deepEqual(bus.getStats().publishLatency, []);
  assert.equal(check(bus.exportBusHealth(), 'slow-admission').status, 'pass');
});

test('all-zero slowCount rows are not counted', () => {
  const report = diagnoseBusHealth(
    baseInput({
      slowAdmission: {
        totalSlow: 0,
        rows: [
          { topic: 'calm-1', slowCount: 0, samples: 10, p99Ms: 5 },
          { topic: 'calm-2', slowCount: 0, samples: 3, p99Ms: 9 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'healthy');
  assert.equal(check(report, 'slow-admission').status, 'pass');
});

test('slowCount rows warn degraded with exact detail and suggestion; huge totals still only warn', () => {
  const report = diagnoseBusHealth(
    baseInput({
      slowAdmission: {
        totalSlow: 7,
        rows: [
          { topic: 'orders', slowCount: 5, samples: 20, p99Ms: 180 },
          { topic: 'payments', slowCount: 2, samples: 8, p99Ms: 140.5 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'slow-admission');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '7 slow publish admission sample(s) in the current window across 2 topic(s) — publish admission (first gate to admission decision) took at or above slowAdmissionThresholdMs for those samples, so an admission gate (schema validation, ACL, admission webhook) on the listed topic(s) may be chronically slow; distinct from slow-handler-invocations (handler synchronous blocking) and slo-misses (handler processing p99); windowed grading, not cumulative — it self-clears once slow samples age out of the rolling publishLatency window: topic "orders" 5 of 20 samples slow (p99 180ms); topic "payments" 2 of 8 samples slow (p99 140.5ms)',
  );
  assert.equal(
    result.suggestion,
    'locate the hot admission gate for the listed topic(s) via getStats().publishLatencyGates (per-gate p99), then review that gate (schema validator, ACL, admission webhook) or whether slowAdmissionThresholdMs still matches admission cost via setAdmissionLatency; confirm via getStats().publishLatency that slowCount returns to 0 as slow samples leave the window',
  );
  for (const c of report.checks) {
    if (c.name !== 'slow-admission') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(
    baseInput({
      slowAdmission: {
        totalSlow: 100_000,
        rows: [{ topic: 'orders', slowCount: 100_000, samples: 100_000, p99Ms: 9_999 }],
      },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'slow-admission').status, 'warn');
});

test('a real bus with a slow admission gate degrades via assemble', () => {
  const clock = controllableClock();
  const bus = new EventBus({
    now: clock.now,
    publishLatency: { windowSize: 4, slowAdmissionThresholdMs: 50 },
  });
  bus.subscribe('t', () => {});
  // Each publish's admission span is exactly 60ms of bus-clock
  // time — at or above the 50ms slow threshold.
  armClockBurningValidator(bus, clock, [60]);
  bus.publish('t', 1);
  bus.publish('t', 2);

  const row = bus.getStats().publishLatency.find((s) => s.topic === 't')!;
  assert.equal(row.samples, 2);
  assert.equal(row.slowCount, 2);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'slow-admission');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^2 slow publish admission sample\(s\) in the current window across 1 topic\(s\)/,
  );
  assert.match(result.detail, /topic "t" 2 of 2 samples slow \(p99 60ms\)$/);
});

test('slow samples evicted from the rolling window self-clear back to pass', () => {
  const clock = controllableClock();
  const bus = new EventBus({
    now: clock.now,
    publishLatency: { windowSize: 4, slowAdmissionThresholdMs: 50 },
  });
  bus.subscribe('t', () => {});
  // One 60ms (slow) admission, then fast 5ms admissions: once
  // four fast samples fill the window the slow sample is
  // evicted and the windowed check self-clears.
  armClockBurningValidator(bus, clock, [60, 5, 5, 5, 5]);
  bus.publish('t', 0);
  assert.equal(check(bus.exportBusHealth(), 'slow-admission').status, 'warn');
  for (let i = 1; i <= 4; i++) bus.publish('t', i);
  const row = bus.getStats().publishLatency.find((s) => s.topic === 't')!;
  assert.equal(row.samples, 4);
  assert.equal(row.slowCount, 0);
  const report = bus.exportBusHealth();
  assert.equal(check(report, 'slow-admission').status, 'pass');
  assert.equal(report.status, 'healthy');
});

test('only topics with slowCount > 0 are listed', () => {
  const report = diagnoseBusHealth(
    baseInput({
      slowAdmission: {
        totalSlow: 3,
        rows: [
          { topic: 'calm', slowCount: 0, samples: 10, p99Ms: 5 },
          { topic: 'hot', slowCount: 3, samples: 6, p99Ms: 200 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'slow-admission');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^3 slow publish admission sample\(s\) in the current window across 1 topic\(s\)/,
  );
  assert.match(result.detail, /topic "hot" 3 of 6 samples slow \(p99 200ms\)/);
  assert.doesNotMatch(result.detail, /calm/);
});

test('more than five slow topics list five and count the rest; still only warn', () => {
  const rows = Array.from({ length: 8 }, (_, i) => ({
    topic: `topic-${i + 1}`,
    slowCount: 2,
    samples: 10,
    p99Ms: 150,
  }));
  const report = diagnoseBusHealth(
    baseInput({ slowAdmission: { totalSlow: 16, rows } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'slow-admission');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^16 slow publish admission sample\(s\) in the current window across 8 topic\(s\)/,
  );
  assert.match(result.detail, /topic "topic-5"/);
  assert.doesNotMatch(result.detail, /topic-6/);
  assert.match(result.detail, /; and 3 more$/);
});

test('the check sits after ack-timeouts, before delayed-schedule-skew, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 83);
  assert.equal(names.indexOf('slow-admission'), names.indexOf('ack-timeouts') + 1);
  assert.equal(names.indexOf('delayed-schedule-skew'), names.indexOf('slow-admission') + 1);
});
