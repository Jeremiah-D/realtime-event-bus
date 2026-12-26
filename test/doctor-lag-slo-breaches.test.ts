/**
 * Doctor `lag-slo-breaches` check (EB-704): the consumer-group
 * lag SLO (`groupLag.slo` `maxLagMessages`/`maxLagMs` +
 * `breachSamples` sustained sampling) counts edge-triggered
 * breach episodes in the cumulative
 * `getStats().lagSloBreaches`, but no check graded it:
 * `consumer-group-lag` only grades current lag over threshold,
 * so once lag fell back and the latch rearmed, a breached SLO
 * left no live signal and `exportBusHealth()` reported healthy.
 * Episodes are only counted while an `onLagSloBreach` callback
 * is installed (`LagSloMonitor.check` returns early without
 * one), so the suggestion also surfaces
 * `lagSloHasBreachCallback`: false means new breaches go
 * uncounted and unpaged. Episode-level count only:
 * not a message count, not the current lag, and
 * `consumer-group-lag` grades the current excursion separately,
 * so the two never double-count. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700/701/702/703):
 * a total above zero warns, never auto-clears, no threshold,
 * never fails. Count only: group ids, topics, and payloads
 * never enter the report, and the live `groupLag` rows and
 * `lagSloHasBreachCallback` are suggestion evidence, not graded
 * themselves. Read-only: `LagSloMonitor` latch and
 * `breachSamples` semantics are unchanged.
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

test('an old snapshot without the field passes (absent means pre-EB-704)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'lag-slo-breaches');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no lag SLO breaches: no counters in this snapshot (it predates EB-704; live stats always carry them, zero when no consumer-group lag SLO ever breached)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ lagSloBreaches: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'lag-slo-breaches');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no lag SLO breaches: 0 consumer-group lag SLO breach episode(s) since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative breach episodes warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ lagSloBreaches: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'lag-slo-breaches');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'lag SLO breaches since start: 3 consumer-group lag SLO breach episode(s) fired — each is one edge-triggered episode (the groupLag.slo maxLagMessages/maxLagMs bound held for breachSamples consecutive samples), not a message count and not the current lag; consumer-group-lag grades current lag over threshold separately, so the two do not double-count, and the counter does not auto-clear when lag falls back and the latch rearms',
  );
  assert.equal(
    result.suggestion,
    'scale the lagging consumer groups or commit offsets for work already done, and check whether the SLO bounds still match drain speed, tuning via setLagSlo if the breaches are unintended; compare getStats().groupLag for current per-group lag and getStats().lagSloHasBreachCallback — episodes are only counted while a breach callback is installed, so false there means new breaches go uncounted and unpaged (install one via setLagSloBreachCallback) — and getStats().lagSloBreaches over time; the counter is cumulative and does not auto-clear',
  );
  for (const c of report.checks) {
    if (c.name !== 'lag-slo-breaches') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single episode already warns; huge counts still only warn, never fail', () => {
  const single = diagnoseBusHealth(baseInput({ lagSloBreaches: { total: 1 } }));
  assert.equal(check(single, 'lag-slo-breaches').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ lagSloBreaches: { total: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'lag-slo-breaches').status, 'warn');
});

test('coexists with consumer-group-lag without double-counting', () => {
  const overRow = {
    groupId: 'orders-group',
    pattern: 'orders',
    topic: 'orders',
    assignedSeq: 250,
    committedSeq: 0,
    lingerHeldToSeq: 0,
    lag: 250,
  };
  const report = diagnoseBusHealth(
    baseInput({ lagSloBreaches: { total: 2 }, groupLag: [overRow] }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'lag-slo-breaches').status, 'warn');
  assert.equal(check(report, 'consumer-group-lag').status, 'warn');
  // Lag back within threshold: the current-lag check passes
  // while the cumulative episode count keeps warning.
  const recovered = diagnoseBusHealth(
    baseInput({
      lagSloBreaches: { total: 2 },
      groupLag: [{ ...overRow, assignedSeq: 250, committedSeq: 250, lag: 0 }],
    }),
  );
  assert.equal(check(recovered, 'consumer-group-lag').status, 'pass');
  assert.equal(check(recovered, 'lag-slo-breaches').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({ lagSloBreaches: { total: 0 }, groupLag: [] }),
  );
  assert.equal(check(clean, 'lag-slo-breaches').status, 'pass');
  assert.equal(check(clean, 'consumer-group-lag').status, 'pass');
});

test('the check sits after throttled-messages in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 62);
  assert.equal(
    names.indexOf('lag-slo-breaches'),
    names.indexOf('throttled-messages') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('lag-slo-breaches') + 5,
  );
});

test('bus integration: a real SLO breach warns, matches getStats, count only, and survives lag recovery and callback removal', async () => {
  // Episodes are only counted while a breach callback is
  // installed; clearing it afterwards must not clear the
  // cumulative count or the warning.
  const events: unknown[] = [];
  const bus = new EventBus({
    groupLag: {
      slo: {
        maxLagMessages: 5,
        breachSamples: 1,
        onLagSloBreach: (e) => events.push(e),
      },
    },
  });
  try {
    bus.subscribeToGroup('orders-group-secret', 'orders', () => {});
    const before = check(bus.exportBusHealth(), 'lag-slo-breaches');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 consumer-group lag SLO breach episode\(s\)/);
    assert.equal(bus.getStats().lagSloHasBreachCallback, true);

    // Lag 1..6: the 6th publish crosses maxLagMessages and,
    // with breachSamples 1, fires the episode. Current lag 6
    // is far under the consumer-group-lag threshold (100), so
    // that check stays clean — no double-count.
    for (let i = 0; i < 6; i += 1) bus.publish('orders', `hunter2-${i}`);
    assert.equal(bus.getStats().lagSloBreaches, 1);
    assert.equal(events.length, 1);
    assert.equal(bus.getStats().groupLag[0].lag, 6);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'lag-slo-breaches');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^lag SLO breaches since start: 1 consumer-group /);
    assert.match(result.detail, /not a message count and not the current lag/);
    assert.match(result.detail, /consumer-group-lag grades current lag/);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.ok(!result.detail.includes('orders-group-secret'));
    assert.ok(!result.suggestion.includes('orders-group-secret'));
    assert.match(result.suggestion, /setLagSlo/);
    assert.match(result.suggestion, /getStats\(\)\.groupLag/);
    assert.match(result.suggestion, /getStats\(\)\.lagSloHasBreachCallback/);
    assert.equal(check(report, 'consumer-group-lag').status, 'pass');

    // Committing every offset drops lag to 0 and rearms the
    // latch, and clearing the breach callback stops future
    // counting; the cumulative episode count (and the warning)
    // stays either way.
    bus.commitOffset('orders-group-secret', 'orders', 6);
    bus.setLagSloBreachCallback(null);
    assert.equal(bus.getStats().lagSloHasBreachCallback, false);
    assert.equal(bus.getStats().groupLag[0].lag, 0);
    assert.equal(bus.getStats().lagSloBreaches, 1);
    const after = check(bus.exportBusHealth(), 'lag-slo-breaches');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 1 consumer-group/);
    assert.equal(
      check(bus.exportBusHealth(), 'consumer-group-lag').status,
      'pass',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: no SLO configured (and a bounds-only SLO) passes as zero', async () => {
  const plain = new EventBus();
  try {
    plain.subscribeToGroup('g', 'orders', () => {});
    for (let i = 0; i < 10; i += 1) plain.publish('orders', i);
    assert.equal(plain.getStats().lagSloBreaches, 0);
    const result = check(plain.exportBusHealth(), 'lag-slo-breaches');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no lag SLO breaches: 0 consumer-group lag SLO breach episode(s) since start',
    );
  } finally {
    await plain.close();
  }
  // Bounds only, no breach callback: lag past the bound is
  // neither counted nor paged (LagSloMonitor.check returns
  // early), so the check passes as zero.
  const unbreached = new EventBus({
    groupLag: { slo: { maxLagMessages: 5, breachSamples: 1 } },
  });
  try {
    unbreached.subscribeToGroup('g', 'orders', () => {});
    for (let i = 0; i < 6; i += 1) unbreached.publish('orders', i);
    assert.equal(unbreached.getStats().lagSloHasBreachCallback, false);
    assert.equal(unbreached.getStats().lagSloBreaches, 0);
    assert.equal(
      check(unbreached.exportBusHealth(), 'lag-slo-breaches').status,
      'pass',
    );
  } finally {
    await unbreached.close();
  }
});
