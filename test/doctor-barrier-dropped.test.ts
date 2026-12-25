/**
 * Doctor `barrier-dropped` check (EB-699): a barrier
 * subscriber's gate discards a cut-marker whose epoch is at or
 * below the highest epoch already seen (epoch monotonicity),
 * counted in the cumulative
 * `getStats().barrier.droppedBarriers` and audited as
 * `barrier_dropped`, but no check graded it: a coordinator
 * whose epoch goes backwards, or a cut-marker arriving out of
 * order, silently lost the cross-topic consistency cut it
 * carried while `exportBusHealth()` reported healthy.
 * Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698):
 * a total above zero warns, never auto-clears, no threshold,
 * never fails. The dropped cut-marker is not a lost data
 * message — data keeps flowing, only that cut was given up.
 * Count only: epochs, topic names, subscriber ids, and
 * payloads never enter the report. Read-only: epoch
 * monotonicity and drop semantics are unchanged, and
 * `heldMessages`/`publishedBarriers`/`releasedMessages` are
 * not graded.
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

test('an old snapshot without the field passes (absent means pre-EB-699)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'barrier-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no dropped barrier cut-markers: no counters in this snapshot (it predates EB-699; live stats always carry them, zero when no out-of-order barrier cut-marker has been dropped)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ barrierDropped: { total: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'barrier-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no dropped barrier cut-markers: 0 barrier cut-marker(s) dropped as out-of-order (epoch at or below the highest seen) since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative drops warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ barrierDropped: { total: 3 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'barrier-dropped');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'dropped barrier cut-markers since start: 3 barrier cut-marker(s) dropped as out-of-order (epoch at or below the highest seen) — the cut-markers were discarded and never armed, so the cross-topic consistency cut they carried was silently given up; no data message was lost, and the counter does not auto-clear',
  );
  assert.equal(
    result.suggestion,
    'check the barrier publisher for epoch monotonicity (a coordinator restart or replay can re-emit old epochs) and inspect the subscription audit log barrier_dropped entries for the dropped epochs; the counter is cumulative and does not auto-clear — and compare getStats().barrier.droppedBarriers',
  );
  for (const c of report.checks) {
    if (c.name !== 'barrier-dropped') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single drop already warns; huge counts still only warn', () => {
  const single = diagnoseBusHealth(
    baseInput({ barrierDropped: { total: 1 } }),
  );
  assert.equal(check(single, 'barrier-dropped').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ barrierDropped: { total: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'barrier-dropped').status, 'warn');
});

test('coexists with barrier-overflowed without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      barrierDropped: { total: 1 },
      barrierOverflowed: { total: 2 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'barrier-dropped').status, 'warn');
  assert.equal(check(report, 'barrier-overflowed').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      barrierDropped: { total: 0 },
      barrierOverflowed: { total: 0 },
    }),
  );
  assert.equal(check(clean, 'barrier-dropped').status, 'pass');
  assert.equal(check(clean, 'barrier-overflowed').status, 'pass');
});

test('the check sits after causal-regressed-messages in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 60);
  assert.equal(
    names.indexOf('barrier-dropped'),
    names.indexOf('causal-regressed-messages') + 1,
  );
  assert.equal(
    names.indexOf('deprecated-schema-publishes'),
    names.indexOf('barrier-dropped') + 1,
  );
  assert.equal(
    names.indexOf('dead-lettered-messages'),
    names.indexOf('deprecated-schema-publishes') + 1,
  );
  assert.equal(
    names.indexOf('topic-rate-limited'),
    names.indexOf('dead-lettered-messages') + 1,
  );
  assert.equal(
    names.indexOf('throttled-messages'),
    names.indexOf('topic-rate-limited') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('throttled-messages') + 4,
  );
});

test('bus integration: a real out-of-order cut-marker warns, matches getStats, count only, and does not auto-clear', async () => {
  const bus = new EventBus();
  try {
    const epochs: number[] = [];
    const received: unknown[] = [];
    bus.subscribe('hunter2-orders', (m) => {
      if (m.barrier !== undefined) epochs.push(m.barrier.epoch);
      else received.push(m.payload);
    }, { barrier: true });
    const before = check(bus.exportBusHealth(), 'barrier-dropped');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 barrier cut-marker\(s\)/);

    bus.publish('hunter2-orders', 'hunter2-cut', { barrier: { epoch: 2 } });
    bus.publish('hunter2-orders', 'm1');
    await flush();
    assert.deepEqual(epochs, [2]);
    assert.deepEqual(received, ['m1']);
    assert.equal(bus.getStats().barrier.droppedBarriers, 0);

    // Regressed epoch: discarded, never delivered, never arms.
    bus.publish('hunter2-orders', 'hunter2-stale-cut', { barrier: { epoch: 1 } });
    await flush();
    assert.deepEqual(epochs, [2]);
    assert.equal(bus.getStats().barrier.droppedBarriers, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'barrier-dropped');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^dropped barrier cut-markers since start: 1 barrier cut-marker\(s\) /);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.match(result.suggestion, /epoch monotonicity/);
    assert.match(result.suggestion, /barrier_dropped/);
    assert.match(result.suggestion, /droppedBarriers$/);

    // A later in-order cut arms cleanly but does not clear the counter.
    bus.publish('hunter2-orders', 'cut3', { barrier: { epoch: 3 } });
    bus.publish('hunter2-orders', 'm2');
    await flush();
    assert.deepEqual(epochs, [2, 3]);
    assert.deepEqual(received, ['m1', 'm2']);
    assert.equal(bus.getStats().barrier.droppedBarriers, 1);
    const after = check(bus.exportBusHealth(), 'barrier-dropped');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 1 barrier cut-marker\(s\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: monotonic epochs pass as zero', async () => {
  const bus = new EventBus();
  try {
    const epochs: number[] = [];
    bus.subscribe('orders', (m) => {
      if (m.barrier !== undefined) epochs.push(m.barrier.epoch);
    }, { barrier: true });
    bus.publish('orders', 'b0', { barrier: { epoch: 0 } });
    bus.publish('orders', 'b1', { barrier: { epoch: 1 } });
    await flush();
    assert.deepEqual(epochs, [0, 1]);
    assert.equal(bus.getStats().barrier.droppedBarriers, 0);
    const result = check(bus.exportBusHealth(), 'barrier-dropped');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no dropped barrier cut-markers: 0 barrier cut-marker(s) dropped as out-of-order (epoch at or below the highest seen) since start',
    );
  } finally {
    await bus.close();
  }
});
