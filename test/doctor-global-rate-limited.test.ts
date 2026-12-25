/**
 * Doctor `global-rate-limited` check (EB-689): the bus-wide
 * global publish rate limit (EB-180, live-tunable via
 * `setGlobalPublishRateLimit`) sheds publishes at admission when
 * its token bucket is exhausted, counted in the cumulative
 * `getStats().globalRateLimitedMessages`. No other check graded
 * it, so a limit set below offered load kept shedding publishes
 * that will never deliver while `exportBusHealth()` reported
 * healthy. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688):
 * any total above zero warns, never auto-clears, no threshold,
 * never fails. A zero total passes, distinguishing no limit
 * configured from a configured limit with zero shed. Read-only:
 * the limiter and admission semantics are unchanged, and topic
 * names and payloads never enter the report.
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

test('an old snapshot without the field passes (absent means pre-EB-689)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'global-rate-limited');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no global rate-limited publishes: no counters in this snapshot (it predates EB-689; live stats always carry them, zero when no global publish rate limit is configured or none ever shed)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero shed with no limit configured passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ globalRateLimited: { total: 0, configured: false } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'global-rate-limited');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no global rate-limited publishes: 0 publish(es) shed by the global publish rate limit since start (no global publish rate limit configured)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero shed with a configured limit passes with distinct detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ globalRateLimited: { total: 0, configured: true } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'global-rate-limited');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no global rate-limited publishes: 0 publish(es) shed by the global publish rate limit since start (global publish rate limit configured, zero shed)',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative shed warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ globalRateLimited: { total: 3, configured: true } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'global-rate-limited');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'global rate-limited publishes since start: 3 publish(es) shed at admission because the global publish rate limit token bucket was exhausted — those publishes were never admitted and will not deliver, and the counter does not auto-clear when the bucket refills',
  );
  assert.equal(
    result.suggestion,
    'check whether the global publish rate limit still matches offered load and raise it via setGlobalPublishRateLimit if the shed is unintended (or shed load upstream); the counter is cumulative and does not auto-clear — and compare getStats().globalRateLimitedMessages',
  );
  for (const c of report.checks) {
    if (c.name !== 'global-rate-limited') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single shed already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(
    baseInput({ globalRateLimited: { total: 1, configured: true } }),
  );
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'global-rate-limited').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ globalRateLimited: { total: 1_000_000, configured: true } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'global-rate-limited').status, 'warn');
});

test('coexists with schema-drift without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      globalRateLimited: { total: 2, configured: true },
      schemaDrifts: { total: 5 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'global-rate-limited').status, 'warn');
  assert.equal(check(report, 'schema-drift').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      globalRateLimited: { total: 0, configured: false },
      schemaDrifts: { total: 0 },
    }),
  );
  assert.equal(check(clean, 'global-rate-limited').status, 'pass');
  assert.equal(check(clean, 'schema-drift').status, 'pass');
});

test('the check sits after schema-drift in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 57);
  assert.equal(names.indexOf('global-rate-limited'), names.indexOf('schema-drift') + 1);
  assert.equal(names.indexOf('outbox-relay-lag'), names.indexOf('publish-rate-limited') + 14);
});

test('bus integration: a real shed warns, matches getStats, count only, and does not auto-clear', async () => {
  let nowMs = 0;
  const bus = new EventBus({
    now: () => nowMs,
    globalPublishRateLimit: { messagesPerSecond: 2, burst: 2 },
  });
  try {
    const received: unknown[] = [];
    bus.subscribe('hunter2-topic', (msg) => received.push(msg.payload));
    const before = check(bus.exportBusHealth(), 'global-rate-limited');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /configured, zero shed\)$/);

    assert.equal(bus.publish('hunter2-topic', 'a'), 1);
    assert.equal(bus.publish('hunter2-topic', 'b'), 1);
    // Bucket exhausted: shed at admission, never delivered.
    assert.equal(bus.publish('hunter2-topic', 'hunter2-payload'), 0);
    await flush();
    assert.deepEqual(received, ['a', 'b']);
    assert.equal(bus.getStats().globalRateLimitedMessages, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'global-rate-limited');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^global rate-limited publishes since start: 1 /);
    assert.ok(!result.detail.includes('hunter2-topic'));
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-topic'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /setGlobalPublishRateLimit/);
    assert.match(result.suggestion, /getStats\(\)\.globalRateLimitedMessages$/);

    // The bucket refills and publishes flow again, but the
    // cumulative counter does not clear: the warning stays.
    nowMs += 1000;
    assert.equal(bus.publish('hunter2-topic', 'c'), 1);
    await flush();
    assert.deepEqual(received, ['a', 'b', 'c']);
    assert.equal(bus.getStats().globalRateLimitedMessages, 1);
    const after = check(bus.exportBusHealth(), 'global-rate-limited');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /^global rate-limited publishes since start: 1 /);
  } finally {
    await bus.close();
  }
});

test('bus integration: no limit configured passes as unconfigured', async () => {
  const bus = new EventBus();
  try {
    const received: number[] = [];
    bus.subscribe('t', (msg) => received.push(msg.payload));
    for (let i = 0; i < 10; i++) assert.equal(bus.publish('t', i), 1);
    await flush();
    assert.deepEqual(received, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    assert.equal(bus.getStats().globalRateLimitedMessages, 0);
    assert.equal(bus.getStats().globalPublishRateLimit, null);
    const result = check(bus.exportBusHealth(), 'global-rate-limited');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no global rate-limited publishes: 0 publish(es) shed by the global publish rate limit since start (no global publish rate limit configured)',
    );
  } finally {
    await bus.close();
  }
});
