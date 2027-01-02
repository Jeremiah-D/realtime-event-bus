/**
 * Doctor `cas-mismatches` check (EB-738): cumulative
 * `publishCompareAndSet` compare failures are counted
 * per topic (`TopicStats.casMismatches`, summed into
 * `BusStats.casMismatches`), but before EB-738 the
 * doctor never graded them, so a writer repeatedly
 * CAS-failing on a stale expected version left
 * `exportBusHealth()` reporting healthy. Each mismatch
 * rejects the whole publish — no seq consumed, nothing
 * delivered. Distinct from `dedup-dropped` /
 * `idempotentHits`, where a duplicate is suppressed but
 * the first copy was already delivered: here the
 * conditional write itself never landed. Cumulative
 * and non-decreasing: total > 0 warns, never fails.
 * Empty/all-zero passes; absent passes (old snapshot).
 * Read-only: compare/reject semantics and the counting
 * point are unchanged.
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

const PASS_DETAIL =
  'no CAS mismatches: 0 conditional publish(es) rejected for a stale expected version/value across the topic(s) in this snapshot';

/** Bus with the state store enabled, as CAS publish requires. */
function busWithStore(): EventBus {
  const bus = new EventBus();
  bus.enableStateStore();
  return bus;
}

test('absent, empty and all-zero summaries pass, including via assemble on a live bus', () => {
  const absent = diagnoseBusHealth(baseInput());
  assert.equal(absent.status, 'healthy');
  const absentCheck = check(absent, 'cas-mismatches');
  assert.equal(absentCheck.status, 'pass');
  assert.equal(
    absentCheck.detail,
    'no CAS mismatches: no cas-mismatches summary in this snapshot (the snapshot predates EB-738)',
  );
  assert.equal(absentCheck.suggestion, 'none');

  for (const summary of [
    { total: 0, rows: [] },
    {
      total: 0,
      rows: [
        { topic: 'cfg.a', casMismatches: 0 },
        { topic: 'cfg.b', casMismatches: 0 },
      ],
    },
  ]) {
    const report = diagnoseBusHealth(baseInput({ casMismatches: summary }));
    assert.equal(report.status, 'healthy');
    const result = check(report, 'cas-mismatches');
    assert.equal(result.status, 'pass');
    assert.equal(result.detail, PASS_DETAIL);
    assert.equal(result.suggestion, 'none');
  }

  // No CAS traffic at all: assemble wires empty rows, total 0.
  const bus = busWithStore();
  const live = check(bus.exportBusHealth(), 'cas-mismatches');
  assert.equal(live.status, 'pass');
  assert.equal(live.detail, PASS_DETAIL);
});

test('constructed mismatched rows warn degraded with total and row detail; huge totals still only warn', () => {
  const report = diagnoseBusHealth(
    baseInput({
      casMismatches: {
        total: 5,
        rows: [
          { topic: 'cfg.a', casMismatches: 2 },
          { topic: 'cfg.b', casMismatches: 0 },
          { topic: 'cfg.c', casMismatches: 3 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cas-mismatches');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    "5 CAS mismatch(es) across 2 topic(s): cfg.a: 2 CAS mismatch(es); cfg.c: 3 CAS mismatch(es); each mismatch means a publishCompareAndSet conditional write was rejected because the writer's expected version/value no longer matched the stored row, so that publish never landed on the bus (no seq consumed, nothing delivered) — distinct from dedup-dropped/idempotentHits, where a duplicate is suppressed but the first copy was already delivered; the count is cumulative and does not fall back when writers resynchronise",
  );
  assert.equal(
    result.suggestion,
    'check for stale writers holding an old expected version: re-read the current row/version (compare expectedVersion against actualVersion on the cas-mismatch rejection) before retrying the conditional write; confirm via getStats().casMismatches that the count stops growing — the existing cumulative count does not fall back',
  );
  assert.ok(!result.detail.includes('cfg.b'), 'zero-mismatch rows are not listed');
  for (const c of report.checks) {
    if (c.name !== 'cas-mismatches') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(
    baseInput({
      casMismatches: { total: 5_000_000, rows: [{ topic: 'cfg.a', casMismatches: 5_000_000 }] },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'cas-mismatches').status, 'warn');
});

test('a real bus CAS compare failure warns via exportBusHealth with the exact row count', () => {
  const bus = busWithStore();
  bus.publish('cfg.service', { replicas: 1 }, { key: 'deploy' });
  const first = bus.publishCompareAndSet('cfg.service', 'deploy', { version: 7 }, { replicas: 9 });
  assert.equal(first.admitted, false);
  assert.equal(first.reason, 'cas-mismatch');
  const second = bus.publishCompareAndSet('cfg.service', 'deploy', { version: 7 }, { replicas: 9 });
  assert.equal(second.admitted, false);
  assert.equal(bus.getStats().casMismatches, 2);

  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cas-mismatches');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^2 CAS mismatch\(es\) across 1 topic\(s\): cfg\.service: 2 CAS mismatch\(es\);/,
  );
  // Topic/count only: the key never leaks into the detail.
  assert.ok(!result.detail.includes('deploy'));
});

test('a successful CAS publish does not warn', () => {
  const bus = busWithStore();
  bus.publish('cfg.service', { replicas: 1 }, { key: 'deploy' });
  const res = bus.publishCompareAndSet('cfg.service', 'deploy', { version: 1 }, { replicas: 2 });
  assert.equal(res.admitted, true);
  assert.equal(bus.getStats().casMismatches, 0);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'healthy');
  const result = check(report, 'cas-mismatches');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, PASS_DETAIL);
});

test('multiple topics list only the ones with compare failures', () => {
  const bus = busWithStore();
  bus.publish('cfg.clean', { v: 1 }, { key: 'k' });
  bus.publish('cfg.stale', { v: 1 }, { key: 'k' });
  assert.equal(
    bus.publishCompareAndSet('cfg.clean', 'k', { version: 1 }, { v: 2 }).admitted,
    true,
  );
  assert.equal(
    bus.publishCompareAndSet('cfg.stale', 'k', { version: 9 }, { v: 2 }).admitted,
    false,
  );
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cas-mismatches');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^1 CAS mismatch\(es\) across 1 topic\(s\): cfg\.stale: 1 CAS mismatch\(es\);/,
  );
  assert.ok(!result.detail.includes('cfg.clean'));
});

test('more than five mismatched topics truncate the listing with an overflow count', () => {
  const rows = Array.from({ length: 7 }, (_, i) => ({
    topic: `cfg.t${i}`,
    casMismatches: i + 1,
  }));
  const report = diagnoseBusHealth(baseInput({ casMismatches: { total: 28, rows } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cas-mismatches');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^28 CAS mismatch\(es\) across 7 topic\(s\): cfg\.t0: 1 CAS mismatch\(es\); cfg\.t1: 2 CAS mismatch\(es\); cfg\.t2: 3 CAS mismatch\(es\); cfg\.t3: 4 CAS mismatch\(es\); cfg\.t4: 5 CAS mismatch\(es\); and 2 more topic\(s\) with CAS mismatches;/,
  );
  assert.ok(!result.detail.includes('cfg.t5'));
  assert.ok(!result.detail.includes('cfg.t6'));
});

test('repeated exportBusHealth is a pure read and the warning is cumulative after resync', () => {
  const bus = busWithStore();
  bus.publish('cfg.service', { replicas: 1 }, { key: 'deploy' });
  assert.equal(
    bus.publishCompareAndSet('cfg.service', 'deploy', { version: 7 }, { replicas: 9 }).admitted,
    false,
  );
  const before = bus.getStats().casMismatches;
  const first = bus.exportBusHealth();
  const second = bus.exportBusHealth();
  assert.deepEqual(second.checks, first.checks);
  assert.equal(bus.getStats().casMismatches, before);
  assert.equal(check(first, 'cas-mismatches').status, 'warn');

  // The writer resynchronises and the conditional write now
  // lands, but the cumulative count does not fall back.
  const healed = bus.publishCompareAndSet('cfg.service', 'deploy', { version: 1 }, { replicas: 2 });
  assert.equal(healed.admitted, true);
  assert.equal(bus.getStats().casMismatches, 1);
  const after = bus.exportBusHealth();
  assert.equal(check(after, 'cas-mismatches').status, 'warn');
  assert.match(check(after, 'cas-mismatches').detail, /^1 CAS mismatch\(es\) across 1 topic\(s\):/);
});

test('the check sits last, after stream-join-emit-errors, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 83);
  assert.equal(names.indexOf('cas-mismatches'), names.indexOf('stream-join-emit-errors') + 1);
  assert.equal(names[names.length - 1], 'cas-mismatches');
});
