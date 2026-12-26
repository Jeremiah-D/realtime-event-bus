/**
 * Doctor `alias-retired-publishes` check (EB-693): publishes to
 * a topic whose migration alias expired (`setTopicAlias` TTL
 * lapsed) are rejected before admission and counted in the
 * cumulative `getStats().aliasRetiredMessages`. The rejection
 * has zero side effects — no sequence number, no durable-log
 * entry, no rate-limit budget — so delivery shows no gap: a
 * producer that never switched to the new topic kept losing
 * every message while `exportBusHealth()` reported healthy.
 * Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692):
 * any total above zero warns, never auto-clears, no threshold,
 * never fails. Read-only: alias expiry and rejection semantics
 * are unchanged, and topic names and payloads never enter the
 * report.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

/** Yields until the bus's scheduled microtask flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

/** A manually-advanced clock handed to the bus via `EventBusOptions.now`. */
function controllableClock(startMs = 1_000) {
  const clock = { nowMs: startMs, now: () => clock.nowMs };
  return clock;
}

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

test('an old snapshot without the field passes (absent means pre-EB-693)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'alias-retired-publishes');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no alias-retired publishes: no counters in this snapshot (it predates EB-693; live stats always carry them, zero when no publish hit a retired migration alias)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero alias-retired publishes passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ aliasRetired: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'alias-retired-publishes');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no alias-retired publishes: 0 publish(es) rejected for a retired migration alias since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative alias-retired publishes warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ aliasRetired: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'alias-retired-publishes');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    "alias-retired publishes since start: 3 publish(es) rejected because the target topic's migration alias expired and the old topic is read-only — each was refused before admission (no sequence number consumed, nothing in the durable log, no rate-limit budget burned), so a producer still writing to the old topic after the migration window closed is losing those messages outright, and the counter does not auto-clear when the producer switches",
  );
  assert.equal(
    result.suggestion,
    'check whether producers have switched from the old topic to the new topic (or extend/re-register the alias via setTopicAlias if the migration is still open); the counter is cumulative and does not auto-clear — and compare getStats().aliasRetiredMessages',
  );
  for (const c of report.checks) {
    if (c.name !== 'alias-retired-publishes') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single alias-retired publish already warns', () => {
  const report = diagnoseBusHealth(baseInput({ aliasRetired: { total: 1 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'alias-retired-publishes');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^alias-retired publishes since start: 1 publish\(es\) /);
});

test('huge counts still only warn (no threshold, never fail)', () => {
  const huge = diagnoseBusHealth(baseInput({ aliasRetired: { total: 1_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'alias-retired-publishes').status, 'warn');
});

test('coexists with unregistered-topic-publishes without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      aliasRetired: { total: 2 },
      unregisteredTopicPublishes: { total: 1, catalogTopics: 1 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'alias-retired-publishes').status, 'warn');
  assert.equal(check(report, 'unregistered-topic-publishes').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      aliasRetired: { total: 0 },
      unregisteredTopicPublishes: { total: 0, catalogTopics: 1 },
    }),
  );
  assert.equal(check(clean, 'alias-retired-publishes').status, 'pass');
  assert.equal(check(clean, 'unregistered-topic-publishes').status, 'pass');
});

test('the check sits after unregistered-topic-publishes in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 63);
  assert.equal(
    names.indexOf('alias-retired-publishes'),
    names.indexOf('unregistered-topic-publishes') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('alias-retired-publishes') + 17,
  );
});

test('bus integration: real alias-retired rejects warn, match getStats, counts only, and do not auto-clear', async () => {
  const clock = controllableClock();
  const bus = new EventBus({ now: clock.now });
  try {
    bus.setTopicAlias('hunter2-old-topic', 'hunter2-new-topic', { ttlMs: 100 });
    const received: unknown[] = [];
    bus.subscribe('hunter2-new-topic', (msg) => received.push(msg.payload));
    const before = check(bus.exportBusHealth(), 'alias-retired-publishes');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 publish\(es\)/);

    // Inside the migration window the old topic still forwards.
    assert.equal(bus.publish('hunter2-old-topic', 'hunter2-payload-a'), 1);
    await flush();
    assert.deepEqual(received, ['hunter2-payload-a']);
    assert.equal(bus.getStats().aliasRetiredMessages, 0);

    // The window closes: the old topic is read-only and the
    // producer still writing to it loses every message.
    clock.nowMs += 101;
    assert.equal(bus.publish('hunter2-old-topic', 'hunter2-payload-b'), 0);
    assert.equal(bus.publish('hunter2-old-topic', 'hunter2-payload-c'), 0);
    await flush();
    assert.deepEqual(received, ['hunter2-payload-a']);
    assert.equal(bus.getStats().aliasRetiredMessages, 2);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'alias-retired-publishes');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^alias-retired publishes since start: 2 publish\(es\) /);
    for (const leaked of ['hunter2-old-topic', 'hunter2-new-topic', 'hunter2-payload-b']) {
      assert.ok(!result.detail.includes(leaked), leaked);
      assert.ok(!result.suggestion.includes(leaked), leaked);
    }
    assert.match(result.suggestion, /setTopicAlias/);
    assert.match(result.suggestion, /getStats\(\)\.aliasRetiredMessages$/);

    // The producer switching to the new topic stops the counter
    // growing but does not clear it: the warning stays.
    assert.equal(bus.publish('hunter2-new-topic', 'd'), 1);
    await flush();
    assert.equal(bus.getStats().aliasRetiredMessages, 2);
    const after = check(bus.exportBusHealth(), 'alias-retired-publishes');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 2 publish\(es\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: a live alias and direct new-topic publishes pass as zero', async () => {
  const clock = controllableClock();
  const bus = new EventBus({ now: clock.now });
  try {
    bus.setTopicAlias('old', 'new', { ttlMs: 10_000 });
    const received: number[] = [];
    bus.subscribe('new', (msg) => received.push(msg.payload));
    for (let i = 0; i < 5; i++) assert.equal(bus.publish('old', i), 1);
    for (let i = 5; i < 10; i++) assert.equal(bus.publish('new', i), 1);
    await flush();
    assert.deepEqual(received, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    assert.equal(bus.getStats().aliasRetiredMessages, 0);
    const result = check(bus.exportBusHealth(), 'alias-retired-publishes');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no alias-retired publishes: 0 publish(es) rejected for a retired migration alias since start',
    );
  } finally {
    await bus.close();
  }
});
