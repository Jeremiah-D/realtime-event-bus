/**
 * Doctor `rebalance-listener-errors` check (EB-652): a throwing
 * `GroupSubscribeOptions.rebalanceListener` callback (EB-209) is
 * isolated so it never blocks the rebalance, and each throw is
 * counted in `getStats().rebalanceListenerErrors`. That counter was
 * the last `*Errors` total in stats the doctor did not cover
 * (EB-637 took the persistence lanes), so a listener that throws on
 * every rebalance — e.g. its `onPartitionsRevoked`
 * `commitOffsetsSync` checkpoint never running — left
 * `exportBusHealth()` reporting healthy. Cumulative warn family
 * (EB-637/646/649/651): any count above zero warns, never
 * auto-clears, no threshold, never fails. Count only — no member,
 * group, or error detail. Read-only: listener isolation semantics
 * are unchanged and nothing is reset.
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

/** Partitions of `after` owned by `memberId`. */
function ownedPartitions(after: Record<number, string>, memberId: string): number[] {
  return Object.entries(after)
    .filter(([, owner]) => owner === memberId)
    .map(([p]) => Number(p))
    .sort((a, b) => a - b);
}

test('an old snapshot without the field passes (absent means pre-EB-652)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'rebalance-listener-errors');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no rebalance listener errors: no counter in this snapshot (it predates EB-652; live stats always carry it, zero when no GroupSubscribeOptions.rebalanceListener callback has thrown)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero errors passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ rebalanceListenerErrors: 0 }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'rebalance-listener-errors');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no rebalance listener errors: 0 rebalance listener callback(s) threw since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative errors warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ rebalanceListenerErrors: 3 }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'rebalance-listener-errors');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'rebalance listener errors since start: 3 rebalance listener callback(s) threw and were isolated — the rebalance itself completed, but the throwing GroupSubscribeOptions.rebalanceListener never ran to completion (e.g. its onPartitionsRevoked commitOffsetsSync checkpoint may not have happened)',
  );
  assert.equal(
    result.suggestion,
    'find and fix the throwing GroupSubscribeOptions.rebalanceListener (onPartitionsAssigned/onPartitionsRevoked) — the counter is cumulative and does not auto-clear — and compare getStats().rebalanceListenerErrors',
  );
  for (const c of report.checks) {
    if (c.name !== 'rebalance-listener-errors') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single error already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ rebalanceListenerErrors: 1 }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'rebalance-listener-errors').status, 'warn');
  const huge = diagnoseBusHealth(baseInput({ rebalanceListenerErrors: 1_000_000 }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'rebalance-listener-errors').status, 'warn');
});

test('the check sits after decrypt-failures in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 24);
  assert.equal(
    names.indexOf('rebalance-listener-errors'),
    names.indexOf('decrypt-failures') + 1,
  );
  assert.equal(names.indexOf('outbox-relay-lag'), names.indexOf('rebalance-listener-errors') + 1);
});

test('bus integration: a throwing revoked listener warns, rebalance still completes', async () => {
  const bus = new EventBus();
  try {
    const rebalanceEvents: string[] = [];
    bus.subscribeToGroup('g', 'pt', () => {}, {
      partitions: 2,
      rebalanceListener: {
        onPartitionsRevoked: () => {
          throw new Error('boom');
        },
      },
      onRebalance: (e) => rebalanceEvents.push(`${e.trigger}:${e.memberId}`),
    });
    assert.equal(bus.getStats().rebalanceListenerErrors, 0);
    assert.equal(check(bus.exportBusHealth(), 'rebalance-listener-errors').status, 'pass');
    const mB = bus.subscribeToGroup('g', 'pt', () => {}, { partitions: 2 });
    // The rebalance completed despite the throw: B owns partitions
    // and the group-level notification still fired.
    const after = bus.getPartitionAssignment('g', 'pt');
    assert.ok(ownedPartitions(after, mB.id).length > 0, 'B must own partitions after the rebalance');
    assert.ok(
      rebalanceEvents.some((e) => e.startsWith('join:')),
      'onRebalance must still fire when the listener throws',
    );
    assert.equal(bus.getStats().rebalanceListenerErrors, 1);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'rebalance-listener-errors');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^rebalance listener errors since start: 1 /);
    assert.match(result.suggestion, /GroupSubscribeOptions\.rebalanceListener/);
    assert.match(result.suggestion, /getStats\(\)\.rebalanceListenerErrors$/);
  } finally {
    await bus.close();
  }
});

test('bus integration: a throwing assigned listener warns, member still owns partitions', async () => {
  const bus = new EventBus();
  try {
    const mA = bus.subscribeToGroup('g', 'pt', () => {}, {
      partitions: 4,
      rebalanceListener: {
        onPartitionsAssigned: () => {
          throw new Error('boom');
        },
      },
    });
    // The first join assigned every partition to A before the
    // callback threw; ownership is unaffected by the isolation.
    assert.deepEqual(ownedPartitions(bus.getPartitionAssignment('g', 'pt'), mA.id), [0, 1, 2, 3]);
    assert.equal(bus.getStats().rebalanceListenerErrors, 1);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    assert.equal(check(report, 'rebalance-listener-errors').status, 'warn');
  } finally {
    await bus.close();
  }
});

test('bus integration: a healthy listener stays pass through a rebalance', async () => {
  const bus = new EventBus();
  try {
    const calls: string[] = [];
    bus.subscribeToGroup('g', 'pt', () => {}, {
      partitions: 2,
      rebalanceListener: {
        onPartitionsAssigned: () => calls.push('assigned'),
        onPartitionsRevoked: () => calls.push('revoked'),
      },
    });
    bus.subscribeToGroup('g', 'pt', () => {}, { partitions: 2 });
    assert.ok(calls.length > 0, 'the listener must have fired');
    assert.equal(bus.getStats().rebalanceListenerErrors, 0);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'healthy');
    assert.equal(
      check(report, 'rebalance-listener-errors').detail,
      'no rebalance listener errors: 0 rebalance listener callback(s) threw since start',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: the warn is cumulative and does not auto-clear', async () => {
  const bus = new EventBus();
  try {
    const mA = bus.subscribeToGroup('g', 'pt', () => {}, {
      partitions: 2,
      rebalanceListener: {
        onPartitionsRevoked: () => {
          throw new Error('boom');
        },
      },
    });
    const mB = bus.subscribeToGroup('g', 'pt', () => {}, { partitions: 2 });
    assert.equal(bus.getStats().rebalanceListenerErrors, 1);
    assert.equal(check(bus.exportBusHealth(), 'rebalance-listener-errors').status, 'warn');
    // B leaves: A regains every partition (assigned, not revoked, so
    // no new throw) — the counter and the warn both persist.
    mB.unsubscribe();
    assert.deepEqual(ownedPartitions(bus.getPartitionAssignment('g', 'pt'), mA.id), [0, 1]);
    assert.equal(bus.getStats().rebalanceListenerErrors, 1);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    assert.match(
      check(report, 'rebalance-listener-errors').detail,
      /^rebalance listener errors since start: 1 /,
    );
  } finally {
    await bus.close();
  }
});
