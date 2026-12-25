/**
 * Doctor `mirror-conflicts` check (EB-687): a mirrored write
 * discarded as stale by per-key last-writer-wins arbitration
 * (EB-131: the incoming HLC did not beat the per-(topic, key)
 * register) increments the cumulative counters
 * (`getStats().mirrorConflicts` / `.mirrorConflictsByTopic`).
 * Arbitration is by design, but no other check graded the
 * loss, so an active-active pair with skewed clocks or racing
 * writers kept discarding writes while `exportBusHealth()`
 * reported healthy. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686):
 * any total above zero warns, never auto-clears, no threshold,
 * never fails. Read-only: HLC arbitration and loop-drop
 * semantics are unchanged, and keys and payloads never enter
 * the report (topic names and counts only).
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
const flushes = async (n: number) => {
  for (let i = 0; i < n; i++) await flush();
};

test('an old snapshot without the field passes (absent means pre-EB-687)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'mirror-conflicts');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no mirror conflicts: no counters in this snapshot (it predates EB-687; live stats always carry them, zero when no mirrored write has been discarded as stale)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero conflicts pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ mirrorConflicts: { total: 0, byTopic: [] } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'mirror-conflicts');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no mirror conflicts: 0 mirrored writes discarded as stale by per-key last-writer-wins arbitration since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative conflicts warn degraded with exact per-topic detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({
      mirrorConflicts: {
        total: 5,
        byTopic: [
          { topic: 'orders', conflicts: 3 },
          { topic: 'billing', conflicts: 2 },
          { topic: 'quiet', conflicts: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'mirror-conflicts');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'mirror conflicts since start: 5 mirrored writes discarded as stale by per-key last-writer-wins arbitration (the incoming HLC did not beat the per-(topic, key) register) — those writes never reached subscribers on this bus and the counter does not auto-clear when mirroring converges: topic "orders": 3 conflict(s); topic "billing": 2 conflict(s)',
  );
  assert.equal(
    result.suggestion,
    'check the active-active writers behind the listed topics (clock skew between buses, concurrent writes to the same key, or looped-back writes arbitrating twice); the counter is cumulative and does not auto-clear — and compare getStats().mirrorConflicts and getStats().mirrorConflictsByTopic',
  );
  for (const c of report.checks) {
    if (c.name !== 'mirror-conflicts') assert.equal(c.status, 'pass', c.name);
  }
});

test('any total above zero already warns, sorted worst-first and truncated to five topics', () => {
  const single = diagnoseBusHealth(
    baseInput({ mirrorConflicts: { total: 1, byTopic: [{ topic: 't', conflicts: 1 }] } }),
  );
  assert.equal(single.status, 'degraded');
  assert.equal(check(single, 'mirror-conflicts').status, 'warn');

  const many = diagnoseBusHealth(
    baseInput({
      mirrorConflicts: {
        total: 28,
        byTopic: [
          { topic: 'a', conflicts: 1 },
          { topic: 'b', conflicts: 7 },
          { topic: 'c', conflicts: 3 },
          { topic: 'd', conflicts: 6 },
          { topic: 'e', conflicts: 2 },
          { topic: 'f', conflicts: 5 },
          { topic: 'g', conflicts: 4 },
        ],
      },
    }),
  );
  const result = check(many, 'mirror-conflicts');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /\(showing 5 of 7 topic\(s\)\): topic "b": 7 conflict\(s\); topic "d": 6 conflict\(s\); topic "f": 5 conflict\(s\); topic "g": 4 conflict\(s\); topic "c": 3 conflict\(s\)$/);
  assert.ok(!result.detail.includes('topic "a"'));
  assert.ok(!result.detail.includes('topic "e"'));
});

test('coexists with delayed-capacity-rejected without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      mirrorConflicts: { total: 1, byTopic: [{ topic: 't', conflicts: 1 }] },
      delayedCapacityRejected: { total: 1, topicTotal: 0, keyTotal: 0 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'mirror-conflicts').status, 'warn');
  assert.equal(check(report, 'delayed-capacity-rejected').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      mirrorConflicts: { total: 0, byTopic: [] },
      delayedCapacityRejected: { total: 0, topicTotal: 0, keyTotal: 0 },
    }),
  );
  assert.equal(check(clean, 'mirror-conflicts').status, 'pass');
  assert.equal(check(clean, 'delayed-capacity-rejected').status, 'pass');
});

test('the check sits after delayed-capacity-rejected in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 55);
  assert.equal(names.indexOf('mirror-conflicts'), names.indexOf('delayed-capacity-rejected') + 1);
  assert.equal(names.indexOf('outbox-relay-lag'), names.indexOf('publish-rate-limited') + 12);
});

test('bus integration: real active-active conflicts warn, match getStats, topic and counts only, and do not auto-clear', async () => {
  const nowA = 10_000;
  const nowB = 1_000;
  const a = new EventBus({ busId: 'eb687-a', now: () => nowA });
  const b = new EventBus({ busId: 'eb687-b', now: () => nowB });
  try {
    assert.equal(check(a.exportBusHealth(), 'mirror-conflicts').status, 'pass');
    a.mirror(b, [{ srcPattern: 'orders' }]);
    b.mirror(a, [{ srcPattern: 'orders' }]);
    b.publish('orders', 'hunter2-payload', { key: 'hunter2-key' });
    a.publish('orders', 'winner', { key: 'hunter2-key' });
    await flushes(6);

    const stats = a.getStats();
    assert.equal(stats.mirrorConflicts, 2); // stale b-write + looped-back a-write
    assert.deepEqual(stats.mirrorConflictsByTopic, [{ topic: 'orders', conflicts: 2 }]);

    const report = a.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'mirror-conflicts');
    assert.equal(result.status, 'warn');
    assert.match(
      result.detail,
      /^mirror conflicts since start: 2 mirrored writes discarded as stale .*topic "orders": 2 conflict\(s\)$/,
    );
    for (const leak of ['hunter2-key', 'hunter2-payload']) {
      assert.ok(!result.detail.includes(leak), leak);
      assert.ok(!result.suggestion.includes(leak), leak);
    }
    assert.match(result.suggestion, /getStats\(\)\.mirrorConflictsByTopic$/);

    // The peer that won arbitration stays clean, and a later
    // converged write does not auto-clear the cumulative warn.
    assert.equal(check(b.exportBusHealth(), 'mirror-conflicts').status, 'pass');
    a.publish('orders', 'later', { key: 'other-key' });
    await flushes(6);
    const after = check(a.exportBusHealth(), 'mirror-conflicts');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /^mirror conflicts since start: \d+ /);
  } finally {
    await a.close();
    await b.close();
  }
});

test('bus integration: unkeyed mirrored writes never warn', async () => {
  const src = new EventBus({ busId: 'eb687-src' });
  const dst = new EventBus({ busId: 'eb687-dst' });
  try {
    dst.mirror(src, [{ srcPattern: 't' }]);
    src.publish('t', { v: 1 });
    src.publish('t', { v: 2 });
    await flushes(3);
    assert.equal(dst.getStats().mirrorConflicts, 0);
    const result = check(dst.exportBusHealth(), 'mirror-conflicts');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no mirror conflicts: 0 mirrored writes discarded as stale by per-key last-writer-wins arbitration since start',
    );
  } finally {
    await src.close();
    await dst.close();
  }
});
