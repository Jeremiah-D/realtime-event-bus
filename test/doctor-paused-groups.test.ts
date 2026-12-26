/**
 * Doctor `paused-groups` check (EB-706): an operator group
 * pause (`pauseGroup`, EB-141) holds delivery to every
 * member while per-member backlogs keep queueing, and the
 * pause is sticky across member churn — a group dissolved
 * and re-created under a paused groupId stays paused, and
 * only `resumeGroup` clears it. No check graded it and
 * `metrics.ts` has no series for it: `paused-topics`
 * (EB-625) grades topic pauses and `maintenance-mode`
 * (EB-638) the bus-wide window, but a forgotten group resume
 * left `exportBusHealth()` healthy while the group's
 * backlog only grew, and a sticky pause on a group that no
 * longer exists was invisible entirely. Live-state grading
 * like the queue-mode `paused-topics` pause: the pause
 * itself sheds nothing, so any paused group warns, never
 * fails, and the check self-clears on `resumeGroup`. Group
 * ids only: member ids, patterns, and payloads never enter
 * the report, and the live `groupLag` rows are suggestion
 * evidence, not graded themselves. Read-only:
 * pause/resume/sticky semantics are unchanged, subscriber
 * `manuallyPaused` pauses are not graded (EB-639 exclusion
 * stands), and no audit action is added.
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

/** Yields until the bus's scheduled flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

test('an old snapshot without the field passes (absent means pre-EB-706)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'paused-groups');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, 'no consumer groups paused');
  assert.equal(result.suggestion, 'none');
});

test('an empty paused list passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ pausedGroups: [] }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'paused-groups');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, 'no consumer groups paused');
  assert.equal(result.suggestion, 'none');
});

test('paused groups warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ pausedGroups: ['billing-workers', 'search-indexers'] }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'paused-groups');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '2 consumer group(s) paused by the operator: "billing-workers", "search-indexers" — delivery to every member is held while per-member backlogs keep queueing (the pause itself sheds nothing), so group lag grows until resumed; the pause is sticky across member churn: a group dissolved and re-created under a paused groupId stays paused, and only resumeGroup clears it',
  );
  assert.equal(
    result.suggestion,
    "if the pause is no longer intended, resumeGroup the listed groupId(s) (resumeGroup needs a live competing set under the groupId, so a dissolved group must be re-created before its sticky pause can be cleared); if it is intended, compare getStats().pausedGroups and watch getStats().groupLag for the held groups' backlog growth",
  );
  for (const c of report.checks) {
    if (c.name !== 'paused-groups') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single paused group already warns; many groups still only warn, never fail', () => {
  const single = diagnoseBusHealth(baseInput({ pausedGroups: ['only-group'] }));
  assert.equal(single.status, 'degraded');
  assert.equal(check(single, 'paused-groups').status, 'warn');
  const many = diagnoseBusHealth(
    baseInput({
      pausedGroups: Array.from({ length: 500 }, (_, i) => `group-${i}`),
    }),
  );
  assert.equal(many.status, 'degraded');
  assert.equal(check(many, 'paused-groups').status, 'warn');
});

test('the check sits after slo-misses in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 62);
  assert.equal(
    names.indexOf('paused-groups'),
    names.indexOf('slo-misses') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('paused-groups') + 3,
  );
});

test('bus integration: pauseGroup warns, resumeGroup passes, group ids only', async () => {
  const bus = new EventBus();
  const seen: unknown[] = [];
  try {
    bus.subscribeToGroup('workers', 'jobs.secret-pattern', (m) =>
      seen.push(m.payload),
    );
    const before = check(bus.exportBusHealth(), 'paused-groups');
    assert.equal(before.status, 'pass');
    assert.equal(before.detail, 'no consumer groups paused');

    assert.equal(bus.pauseGroup('workers'), true);
    bus.publish('jobs.secret-pattern', 'hunter2-payload');
    await flush();
    assert.deepEqual(seen, []);
    assert.deepEqual(bus.getStats().pausedGroups, ['workers']);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'paused-groups');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^1 consumer group\(s\) paused by the operator: "workers" /);
    assert.match(result.detail, /sticky across member churn/);
    assert.match(result.detail, /only resumeGroup clears it/);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.ok(!result.detail.includes('jobs.secret-pattern'));
    assert.ok(!result.suggestion.includes('jobs.secret-pattern'));
    assert.match(result.suggestion, /resumeGroup/);
    assert.match(result.suggestion, /getStats\(\)\.pausedGroups/);
    assert.match(result.suggestion, /getStats\(\)\.groupLag/);

    assert.equal(bus.resumeGroup('workers'), true);
    await flush();
    assert.deepEqual(seen, ['hunter2-payload']);
    assert.deepEqual(bus.getStats().pausedGroups, []);
    const after = check(bus.exportBusHealth(), 'paused-groups');
    assert.equal(after.status, 'pass');
    assert.equal(after.detail, 'no consumer groups paused');
  } finally {
    await bus.close();
  }
});

test('bus integration: the sticky pause survives full member churn and keeps warning', async () => {
  const bus = new EventBus();
  try {
    const old = bus.subscribeToGroup('ephemeral', 'jobs.*', () => {});
    assert.equal(bus.pauseGroup('ephemeral'), true);
    old.unsubscribe();
    // The group no longer exists, but the pause is sticky:
    // stats still list it and the doctor still warns. It
    // cannot be cleared yet — resumeGroup needs a live
    // competing set under the groupId.
    assert.deepEqual(bus.getStats().pausedGroups, ['ephemeral']);
    assert.throws(() => bus.resumeGroup('ephemeral'), RangeError);
    const dissolved = check(bus.exportBusHealth(), 'paused-groups');
    assert.equal(dissolved.status, 'warn');
    assert.match(dissolved.detail, /"ephemeral"/);

    // Re-creating the group under the same groupId inherits
    // the pause; only resumeGroup clears it.
    const seen: unknown[] = [];
    bus.subscribeToGroup('ephemeral', 'jobs.*', (m) => seen.push(m.payload));
    bus.publish('jobs.email', 'held');
    await flush();
    assert.deepEqual(seen, []);
    assert.equal(check(bus.exportBusHealth(), 'paused-groups').status, 'warn');

    assert.equal(bus.resumeGroup('ephemeral'), true);
    await flush();
    assert.deepEqual(seen, ['held']);
    assert.equal(check(bus.exportBusHealth(), 'paused-groups').status, 'pass');
  } finally {
    await bus.close();
  }
});
