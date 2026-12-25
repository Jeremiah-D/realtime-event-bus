/**
 * Doctor `deprecated-schema-publishes` check (EB-700): a
 * publish admitted under a superseded schema version inside
 * its `graceMs` migration window is counted in the
 * cumulative `getStats().deprecatedSchemaVersions` /
 * per-topic `TopicStats.deprecatedSchemaVersions`, but no
 * check graded it: producers that never migrate keep
 * publishing happily until the window closes, then their
 * publishes are rejected wholesale while
 * `exportBusHealth()` reported healthy all along.
 * Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699):
 * a total above zero warns, never auto-clears, no
 * threshold, never fails. The messages were accepted, not
 * lost. Topic names and counts only: payloads and
 * schema-version details never enter the report.
 * Read-only: grace-window admission and rejection
 * semantics are unchanged, and `schema-drift` /
 * `alias-retired-publishes` are not graded here.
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

test('an old snapshot without the field passes (absent means pre-EB-700)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'deprecated-schema-publishes');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no deprecated-schema publishes: no counters in this snapshot (it predates EB-700; live stats always carry them, zero when no publish has been admitted under a superseded schema version inside its grace window)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ deprecatedSchemaPublishes: { total: 0, byTopic: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'deprecated-schema-publishes');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no deprecated-schema publishes: 0 publish(es) admitted under a superseded schema version inside its graceMs migration window since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative admissions warn degraded with exact detail and suggestion, worst topics first', () => {
  const report = diagnoseBusHealth(
    baseInput({
      deprecatedSchemaPublishes: {
        total: 5,
        byTopic: [
          { topic: 'payments', deprecated: 2 },
          { topic: 'orders', deprecated: 3 },
          { topic: 'quiet', deprecated: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'deprecated-schema-publishes');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'deprecated-schema publishes since start: 5 publish(es) admitted under a superseded schema version inside its graceMs migration window — the messages were accepted, not lost, but producers still speaking the old schema will be rejected once the window closes, and the counter does not auto-clear: topic "orders": 3 deprecated; topic "payments": 2 deprecated',
  );
  assert.equal(
    result.suggestion,
    'check producer schema migration progress on the listed topics and how much of the graceMs window remains before old-version publishes start being rejected; the counter is cumulative and does not auto-clear — and compare getStats().deprecatedSchemaVersions and the per-topic deprecatedSchemaVersions rows',
  );
  for (const c of report.checks) {
    if (c.name !== 'deprecated-schema-publishes') assert.equal(c.status, 'pass', c.name);
  }
});

test('topic list truncates to five with a showing note', () => {
  const byTopic = Array.from({ length: 7 }, (_, i) => ({
    topic: `t${i}`,
    deprecated: 7 - i,
  }));
  const report = diagnoseBusHealth(
    baseInput({ deprecatedSchemaPublishes: { total: 28, byTopic } }),
  );
  const result = check(report, 'deprecated-schema-publishes');
  assert.match(result.detail, /\(showing 5 of 7 topic\(s\)\): topic "t0": 7 deprecated/);
  assert.ok(!result.detail.includes('"t5"'));
  assert.ok(!result.detail.includes('"t6"'));
});

test('a single admission already warns; huge counts still only warn', () => {
  const single = diagnoseBusHealth(
    baseInput({
      deprecatedSchemaPublishes: { total: 1, byTopic: [{ topic: 'orders', deprecated: 1 }] },
    }),
  );
  assert.equal(check(single, 'deprecated-schema-publishes').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ deprecatedSchemaPublishes: { total: 1_000_000, byTopic: [] } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'deprecated-schema-publishes').status, 'warn');
});

test('coexists with schema-drift and alias-retired-publishes without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      deprecatedSchemaPublishes: { total: 1, byTopic: [{ topic: 'orders', deprecated: 1 }] },
      schemaDrifts: { total: 2 },
      aliasRetired: { total: 3 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'deprecated-schema-publishes').status, 'warn');
  assert.equal(check(report, 'schema-drift').status, 'warn');
  assert.equal(check(report, 'alias-retired-publishes').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      deprecatedSchemaPublishes: { total: 0, byTopic: [] },
      schemaDrifts: { total: 0 },
      aliasRetired: { total: 0 },
    }),
  );
  assert.equal(check(clean, 'deprecated-schema-publishes').status, 'pass');
  assert.equal(check(clean, 'schema-drift').status, 'pass');
  assert.equal(check(clean, 'alias-retired-publishes').status, 'pass');
});

test('the check sits after barrier-dropped in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 58);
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
    names.indexOf('throttled-messages') + 2,
  );
});

test('bus integration: a real graced old-version publish warns, matches getStats, and does not auto-clear', async () => {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now });
  try {
    const seen: unknown[] = [];
    bus.subscribe('orders', (msg) => seen.push(msg.payload));
    bus.setTopicSchemaVersion('orders', 0, (p) => (p as { v?: number })?.v === 0);
    bus.setTopicSchemaVersion('orders', 1, (p) => (p as { v?: number })?.v === 1, {
      graceMs: 60_000,
    });
    const before = check(bus.exportBusHealth(), 'deprecated-schema-publishes');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 publish\(es\)/);

    // Latest-version publish: admitted, not deprecated.
    assert.equal(bus.publish('orders', { v: 1 }), 1);
    await flush();
    assert.equal(bus.getStats().deprecatedSchemaVersions, 0);

    // Old version inside grace: admitted and counted.
    assert.equal(
      bus.publish('orders', { v: 0, secret: 'hunter2' }, { schemaVersion: 0 }),
      1,
    );
    await flush();
    assert.equal(seen.length, 2);
    assert.equal(bus.getStats().deprecatedSchemaVersions, 1);
    assert.equal(
      bus.getStats().topics.find((row) => row.topic === 'orders')
        ?.deprecatedSchemaVersions,
      1,
    );

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'deprecated-schema-publishes');
    assert.equal(result.status, 'warn');
    assert.match(
      result.detail,
      /^deprecated-schema publishes since start: 1 publish\(es\) /,
    );
    assert.match(result.detail, /topic "orders": 1 deprecated$/);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.match(result.suggestion, /graceMs window/);
    assert.match(result.suggestion, /deprecatedSchemaVersions rows$/);

    // Producer migrates to the latest version; counter stays.
    assert.equal(bus.publish('orders', { v: 1 }), 1);
    await flush();
    assert.equal(bus.getStats().deprecatedSchemaVersions, 1);
    const after = check(bus.exportBusHealth(), 'deprecated-schema-publishes');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 1 publish\(es\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: latest-version-only publishes pass as zero', async () => {
  const bus = new EventBus();
  try {
    bus.subscribe('orders', () => {});
    bus.setTopicSchemaVersion('orders', 0, (p) => (p as { v?: number })?.v === 0);
    bus.setTopicSchemaVersion('orders', 1, (p) => (p as { v?: number })?.v === 1, {
      graceMs: 60_000,
    });
    assert.equal(bus.publish('orders', { v: 1 }), 1);
    await flush();
    assert.equal(bus.getStats().deprecatedSchemaVersions, 0);
    const result = check(bus.exportBusHealth(), 'deprecated-schema-publishes');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no deprecated-schema publishes: 0 publish(es) admitted under a superseded schema version inside its graceMs migration window since start',
    );
  } finally {
    await bus.close();
  }
});
