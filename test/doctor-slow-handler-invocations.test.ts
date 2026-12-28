/**
 * Doctor `slow-handler-invocations` check (EB-712): slow-handler
 * offload (EB-191) counts handler invocations whose synchronous
 * execution exceeded their subscriber's threshold (default
 * 100ms) cumulatively in `getStats().slowHandlers`, but the
 * doctor never graded them and metrics/OTLP carry only the
 * `lastMs` gauge — without an `onSlowHandler` callback, an event
 * loop repeatedly blocked by synchronous handlers was completely
 * silent while `exportBusHealth()` reported healthy
 * (`slow-subscribers` only grades queue-dwell p99, not the
 * handler's own synchronous blocking). Cumulative family: count
 * above zero warns, never fails, and does not clear when
 * handlers speed up again; `lastMs` is evidence only and never
 * graded on its own. Counts only — never subscriber ids,
 * patterns, or payloads. Read-only: slow-handler threshold /
 * offload semantics are unchanged.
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

test('an old snapshot without the field passes (absent means pre-EB-712)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'slow-handler-invocations');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no slow-handler synchronous-blocking invocations: no counters in this snapshot (it predates EB-712; live stats always carry them, all zero when no handler invocation has exceeded its slow-handler threshold)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero count passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ slowHandlers: { count: 0, lastMs: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'slow-handler-invocations');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no slow-handler synchronous-blocking invocations: 0 handler invocation(s) exceeded their slow-handler threshold since start (last 0ms is evidence only and is not graded on its own)',
  );
  assert.equal(result.suggestion, 'none');
});

test('count above zero warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ slowHandlers: { count: 3, lastMs: 150 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'slow-handler-invocations');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'slow-handler synchronous-blocking invocations since start: 3 handler invocation(s) exceeded their slow-handler threshold (most recent 150ms) — each one blocked the event loop synchronously for its full handler run before the rest of its drain moved to a macrotask (no messages are dropped by the offload; the remaining messages keep their order and are delivered on the continuation), which is distinct from slow-subscribers queue-dwell p99: that grades time messages spent waiting in queue, not time a handler itself spent blocking synchronously; these are cumulative totals, so they do not clear when handlers speed up again',
  );
  assert.equal(
    result.suggestion,
    'locate the synchronously blocking handler(s) (install onSlowHandler to attribute them per subscriber) and split the synchronous work or make it asynchronous so one invocation cannot hold the event loop, and review the slow-handler thresholds via setSlowHandler / setDefaultSlowHandler against normal handler runtimes; compare getStats().slowHandlers over time — a flat total is history, a climbing one is ongoing',
  );
  for (const c of report.checks) {
    if (c.name !== 'slow-handler-invocations') {
      assert.equal(c.status, 'pass', c.name);
    }
  }
});

test('lastMs above zero with count zero does not warn (lastMs is evidence only)', () => {
  const report = diagnoseBusHealth(baseInput({ slowHandlers: { count: 0, lastMs: 250 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'slow-handler-invocations');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no slow-handler synchronous-blocking invocations: 0 handler invocation(s) exceeded their slow-handler threshold since start (last 250ms is evidence only and is not graded on its own)',
  );
  assert.equal(result.suggestion, 'none');
});

test('the check sits after dormant-recurring-jobs, before replay-failures, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 70);
  assert.equal(
    names.indexOf('slow-handler-invocations'),
    names.indexOf('dormant-recurring-jobs') + 1,
  );
  assert.equal(names.indexOf('replay-failures'), names.indexOf('slow-handler-invocations') + 1);
});

test('a real slow handler degrades exportBusHealth', async () => {
  const clock = { nowMs: 1_000 };
  const bus = new EventBus({ now: () => clock.nowMs });
  try {
    bus.subscribe(
      't',
      () => {
        // Simulate a slow handler by advancing the bus clock itself —
        // the same convention test/slow-handler.test.ts uses.
        clock.nowMs += 150;
      },
      { slowHandler: { thresholdMs: 100 } },
    );
    assert.equal(check(bus.exportBusHealth(), 'slow-handler-invocations').status, 'pass');
    bus.publish('t', 'm1');
    await flush();
    assert.deepEqual(bus.getStats().slowHandlers, { count: 1, lastMs: 150 });
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'slow-handler-invocations');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^slow-handler synchronous-blocking invocations since start: 1 /);
    assert.match(result.detail, /most recent 150ms/);
    for (const c of report.checks) {
      if (c.name !== 'slow-handler-invocations') {
        assert.equal(c.status, 'pass', c.name);
      }
    }
  } finally {
    await bus.close();
  }
});

test('a fast handler never trips the check', async () => {
  const clock = { nowMs: 1_000 };
  const bus = new EventBus({ now: () => clock.nowMs });
  try {
    const delivered: string[] = [];
    bus.subscribe('t', (msg) => delivered.push(String(msg.payload)), {
      slowHandler: { thresholdMs: 100 },
    });
    bus.publish('t', 'a');
    bus.publish('t', 'b');
    await flush();
    assert.deepEqual(delivered, ['a', 'b']);
    assert.deepEqual(bus.getStats().slowHandlers, { count: 0, lastMs: 0 });
    const report = bus.exportBusHealth();
    assert.equal(check(report, 'slow-handler-invocations').status, 'pass');
    assert.equal(report.status, 'healthy');
  } finally {
    await bus.close();
  }
});
