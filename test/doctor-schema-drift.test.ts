/**
 * Doctor `schema-drift` check (EB-688): a per-topic payload
 * fingerprint watcher (EB-200, `setTopicSchemaFingerprint` +
 * `promoteTopicSchemaFingerprint`) that sees an admitted publish
 * whose field-path set differs from the promoted baseline fires
 * `onDrift` and increments the cumulative counter
 * (`getStats().schemaDrifts`). Detection is observe-only — drift
 * never blocks the publish — and no other check graded it, so a
 * producer silently changing payload shape kept publishing while
 * `exportBusHealth()` reported healthy. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687):
 * any total above zero warns, never auto-clears, no threshold,
 * never fails. Read-only: fingerprint watching and admission
 * semantics are unchanged, and topic names and payloads never
 * enter the report.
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

test('an old snapshot without the field passes (absent means pre-EB-688)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'schema-drift');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no payload schema drift: no counters in this snapshot (it predates EB-688; live stats always carry them, zero when no fingerprint watcher ever detected drift)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero schema drifts pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ schemaDrifts: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'schema-drift');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no payload schema drift: 0 payload structural drift events detected by fingerprint watchers since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative schema drifts warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ schemaDrifts: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'schema-drift');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    "payload schema drift since start: 3 payload structural drift events detected by fingerprint watchers (an admitted publish's field-path set differed from the promoted baseline) — detection is observe-only and never blocked those publishes, so a producer may have silently changed payload shape, and the counter does not auto-clear when later publishes match the baseline again",
  );
  assert.equal(
    result.suggestion,
    'check the producers behind the watched topics for a silent payload shape change (fields added or removed against the promoted fingerprint baseline) and whether the baseline should be re-promoted via setTopicSchemaFingerprint/promoteTopicSchemaFingerprint once the new shape is intended; the counter is cumulative and does not auto-clear — and compare getStats().schemaDrifts',
  );
  for (const c of report.checks) {
    if (c.name !== 'schema-drift') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single schema drift already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ schemaDrifts: { total: 1 } }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'schema-drift').status, 'warn');
  const huge = diagnoseBusHealth(baseInput({ schemaDrifts: { total: 1_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'schema-drift').status, 'warn');
});

test('coexists with mirror-conflicts without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      schemaDrifts: { total: 2 },
      mirrorConflicts: { total: 5, byTopic: [{ topic: 'orders', conflicts: 5 }] },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'schema-drift').status, 'warn');
  assert.equal(check(report, 'mirror-conflicts').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      schemaDrifts: { total: 0 },
      mirrorConflicts: { total: 0, byTopic: [] },
    }),
  );
  assert.equal(check(clean, 'schema-drift').status, 'pass');
  assert.equal(check(clean, 'mirror-conflicts').status, 'pass');
});

test('the check sits after mirror-conflicts in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 59);
  assert.equal(names.indexOf('schema-drift'), names.indexOf('mirror-conflicts') + 1);
  assert.equal(names.indexOf('outbox-relay-lag'), names.indexOf('publish-rate-limited') + 16);
});

test('bus integration: a real drift warns, matches getStats, count only, and does not auto-clear', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    const drifts: unknown[] = [];
    bus.subscribe('hunter2-topic', (msg) => received.push(msg.payload));
    bus.setTopicSchemaFingerprint('hunter2-topic', {
      onDrift: (d) => drifts.push(d),
    });
    assert.equal(check(bus.exportBusHealth(), 'schema-drift').status, 'pass');
    // Sampling mode: learn the baseline shape, no drift yet.
    bus.publish('hunter2-topic', { id: 1, amount: 100 });
    await flush();
    assert.equal(bus.promoteTopicSchemaFingerprint('hunter2-topic'), true);
    // Same shape: still no drift.
    bus.publish('hunter2-topic', { id: 2, amount: 250 });
    await flush();
    assert.equal(drifts.length, 0);
    assert.equal(bus.getStats().schemaDrifts, 0);
    assert.equal(check(bus.exportBusHealth(), 'schema-drift').status, 'pass');

    // Producer silently adds a field: drift fires, but the
    // publish is still delivered (observe-only).
    bus.publish('hunter2-topic', { id: 3, amount: 300, hunter2Field: 'hunter2-payload' });
    await flush();
    assert.equal(drifts.length, 1);
    assert.deepEqual(received[2], { id: 3, amount: 300, hunter2Field: 'hunter2-payload' });
    assert.equal(bus.getStats().schemaDrifts, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'schema-drift');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^payload schema drift since start: 1 /);
    assert.ok(!result.detail.includes('hunter2-topic'));
    assert.ok(!result.detail.includes('hunter2Field'));
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-topic'));
    assert.ok(!result.suggestion.includes('hunter2Field'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.schemaDrifts$/);

    // A later publish matching the baseline again does not clear
    // the cumulative counter: the warning stays.
    bus.publish('hunter2-topic', { id: 4, amount: 400 });
    await flush();
    assert.equal(bus.getStats().schemaDrifts, 1);
    const after = check(bus.exportBusHealth(), 'schema-drift');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /^payload schema drift since start: 1 /);
  } finally {
    await bus.close();
  }
});

test('bus integration: matching shapes never warn', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (msg) => received.push(msg.payload));
    bus.setTopicSchemaFingerprint('t', { onDrift: () => {} });
    bus.publish('t', { a: 1 });
    await flush();
    assert.equal(bus.promoteTopicSchemaFingerprint('t'), true);
    bus.publish('t', { a: 2 });
    await flush();
    assert.deepEqual(received, [{ a: 1 }, { a: 2 }]);
    assert.equal(bus.getStats().schemaDrifts, 0);
    const result = check(bus.exportBusHealth(), 'schema-drift');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no payload schema drift: 0 payload structural drift events detected by fingerprint watchers since start',
    );
  } finally {
    await bus.close();
  }
});
