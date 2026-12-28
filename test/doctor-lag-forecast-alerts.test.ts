/**
 * Doctor `lag-forecast-alerts` check (EB-714): predictive lag
 * forecasting (`SubscribeOptions.lagForecast`, EB-183) sets an
 * `alerted` latch on `getStats().lagForecast` rows when the
 * fitted watermark trend predicts the queue will reach its lag
 * threshold within the forecast horizon, yet the doctor never
 * graded it — the health report stayed healthy until an actual
 * breach, so the early warning was invisible to anyone polling
 * `exportBusHealth()` (the `onLagForecast` callback, which must
 * be installed for the latch to set, fires only once per
 * excursion). Live family: any set latch warns, never fails,
 * and self-clears when the trend flattens or the queue drains;
 * trend rows without a set latch are not graded, and neither
 * slope nor confidence is graded on its own. This prediction
 * is distinct from `lag-slo-breaches` (breaches that already
 * happened), so the two do not double-count. Rows carry id /
 * pattern / watermark / predicted crossing / confidence only
 * (at most five listed) — never payloads. Read-only: forecast
 * fit, latch set/clear, and callback semantics are unchanged.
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

test('an old snapshot without the field passes (absent means pre-EB-714)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'lag-forecast-alerts');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no lag-forecast alerts: no rows in this snapshot (it predates EB-714; live stats always carry them, empty when no subscriber forecast alert latch is set)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero alerted rows pass with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ lagForecastAlerts: { count: 0, rows: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'lag-forecast-alerts');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no lag-forecast alerts: no subscriber queue is forecast to reach its lag threshold within its forecast horizon (trend rows without a set alert latch are not graded here)',
  );
  assert.equal(result.suggestion, 'none');
});

test('alerted rows warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({
      lagForecastAlerts: {
        count: 2,
        rows: [
          {
            subscriberId: 'sub-1',
            pattern: 'orders.*',
            watermarkMs: 300,
            forecastMsAtThreshold: 700,
            confidence: 0.99,
          },
          {
            subscriberId: 'sub-2',
            pattern: 'ticks',
            watermarkMs: 450.5,
            confidence: 1,
          },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'lag-forecast-alerts');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '2 subscriber(s) have a set lag-forecast alert latch \u2014 the fitted watermark trend predicts each queue will reach its lag threshold within its forecast horizon, an early warning before any actual breach (distinct from lag-slo-breaches, which grades breaches that already happened, so the two do not double-count): subscriber "sub-1" pattern "orders.*" watermark 300ms forecast threshold crossing in 700ms confidence 0.99; subscriber "sub-2" pattern "ticks" watermark 450.5ms forecast threshold crossing time unavailable confidence 1.00',
  );
  assert.equal(
    result.suggestion,
    'scale or speed up the slow consumer(s) or slow the producer(s) feeding each pattern before the predicted crossing, and review the forecast threshold and horizon via setLagForecast against normal watermark growth; confirm via getStats().lagForecast that each alerted latch has cleared as the queue drains',
  );
  for (const c of report.checks) {
    if (c.name !== 'lag-forecast-alerts') {
      assert.equal(c.status, 'pass', c.name);
    }
  }
});

test('more than five alerted rows list five and count the rest; still only warn', () => {
  const rows = Array.from({ length: 8 }, (_, i) => ({
    subscriberId: `sub-${i + 1}`,
    pattern: `topic.${i + 1}`,
    watermarkMs: 100 + i,
    forecastMsAtThreshold: 500,
    confidence: 0.9,
  }));
  const report = diagnoseBusHealth(
    baseInput({ lagForecastAlerts: { count: rows.length, rows } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'lag-forecast-alerts');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^8 subscriber\(s\) have a set lag-forecast alert latch/);
  assert.match(result.detail, /subscriber "sub-5" pattern "topic\.5"/);
  assert.doesNotMatch(result.detail, /sub-6/);
  assert.match(result.detail, /; and 3 more$/);
});

test('the check sits after replay-failures, before inflight-saturation, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 74);
  assert.equal(names.indexOf('lag-forecast-alerts'), names.indexOf('replay-failures') + 1);
  assert.equal(names.indexOf('inflight-saturation'), names.indexOf('lag-forecast-alerts') + 1);
});

test('a growing queue sets the latch and degrades until it drains and self-clears', async () => {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now });
  let fired = 0;
  const sub = bus.subscribe('t', () => {}, {
    lagForecast: {
      thresholdMs: 1000,
      onLagForecast: () => {
        fired += 1;
      },
    },
  });
  for (let i = 0; i < 4; i++) {
    bus.publish('t', i); // queue grows; no flush, so nothing drains
    clock.nowMs += 100;
  }
  assert.equal(fired, 1);
  const row = bus.getStats().lagForecast[0];
  assert.equal(row.alerted, true);
  assert.equal(row.watermarkMs, 400);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'lag-forecast-alerts');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    new RegExp(
      `subscriber "${sub.id}" pattern "t" watermark 400ms forecast threshold crossing in 600ms confidence 1\\.00`,
    ),
  );

  // Live grading: draining collapses the watermark, the
  // prediction clears, and the latch re-arms.
  await flush();
  assert.equal(bus.getStats().lagForecast[0].alerted, false);
  assert.equal(check(bus.exportBusHealth(), 'lag-forecast-alerts').status, 'pass');
  bus.destroy?.();
});

test('a trend row without a set latch is not graded', async () => {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now });
  // Threshold-less reporting: samples accumulate a trend but
  // the latch can never set.
  bus.subscribe('t', () => {}, { lagForecast: true });
  for (let i = 0; i < 5; i++) {
    bus.publish('t', i);
    clock.nowMs += 100;
  }
  const row = bus.getStats().lagForecast[0];
  assert.equal(row.samples, 5);
  assert.equal(row.alerted, false);
  const report = bus.exportBusHealth();
  assert.equal(check(report, 'lag-forecast-alerts').status, 'pass');
  assert.equal(report.status, 'healthy');
  await flush();
  bus.destroy?.();
});

test('only the alerted subscriber is listed when another trend row is calm', async () => {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now });
  const hot = bus.subscribe('hot', () => {}, {
    lagForecast: { thresholdMs: 1000, onLagForecast: () => {} },
  });
  const calm = bus.subscribe('calm', () => {}, { lagForecast: true });
  for (let i = 0; i < 4; i++) {
    bus.publish('hot', i);
    bus.publish('calm', i);
    clock.nowMs += 100;
  }
  const rows = bus.getStats().lagForecast;
  assert.equal(rows.find((r) => r.pattern === 'hot')!.alerted, true);
  assert.equal(rows.find((r) => r.pattern === 'calm')!.alerted, false);
  const result = check(bus.exportBusHealth(), 'lag-forecast-alerts');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, new RegExp(`subscriber "${hot.id}" pattern "hot"`));
  assert.doesNotMatch(result.detail, new RegExp(calm.id));
  assert.doesNotMatch(result.detail, /pattern "calm"/);
  await flush();
  bus.destroy?.();
});
