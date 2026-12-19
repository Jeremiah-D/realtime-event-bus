/**
 * Doctor `lineage-cycle-rejections` check (EB-665): a publish refused
 * at admission because its lineage already visited the topic (a
 * forwarding loop) or its hop count reached `maxLineageHops` is
 * counted in `getStats().lineageCycleRejections` /
 * `TopicStats.lineageCycleRejections` with zero side effects — but
 * that counter never reached the doctor, so a misconfigured
 * forwarding topology kept refusing publishes while
 * `exportBusHealth()` reported healthy. Cumulative warn family
 * (EB-646/649/651/652/656/658/662): any total above zero warns, never
 * auto-clears, no threshold, never fails. Detail carries total and
 * per-topic counts only — never payloads or lineage hops. Read-only:
 * lineage admission and counting semantics are unchanged.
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

const looping = {
  originTopic: 'x',
  hops: [
    { topic: 'x', at: 1 },
    { topic: 'y', at: 2 },
  ],
};

test('an old snapshot without the field passes (absent means pre-EB-665)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'lineage-cycle-rejections');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no lineage cycle rejections: no counters in this snapshot (it predates EB-665; live stats always carry them, zero when no publish has been lineage-rejected)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero rejections passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ lineageCycleRejections: { total: 0, byTopic: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'lineage-cycle-rejections');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no lineage cycle rejections: 0 publish(es) refused for a lineage cycle or hop-depth limit since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative rejections warn degraded, byTopic worst first', () => {
  const report = diagnoseBusHealth(
    baseInput({
      lineageCycleRejections: {
        total: 9,
        byTopic: [
          { topic: 'orders.created', failures: 2 },
          { topic: 'payments.settled', failures: 7 },
          { topic: 'idle.topic', failures: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'lineage-cycle-rejections');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'lineage cycle rejections since start: 9 publish(es) refused at admission because the lineage already visited the topic (forwarding loop) or the hop count reached maxLineageHops — refused with zero side effects, so those publishes never reached subscribers: topic "payments.settled": 7 rejection(s); topic "orders.created": 2 rejection(s)',
  );
  assert.equal(
    result.suggestion,
    'inspect the forwarding topology for the listed topics and break the loop (or raise maxLineageHops via setLineage if the chain is legitimately deep) — the counter is cumulative and does not auto-clear — and compare getStats().lineageCycleRejections',
  );
  for (const c of report.checks) {
    if (c.name !== 'lineage-cycle-rejections') assert.equal(c.status, 'pass', c.name);
  }
});

test('detail truncates to the worst five topics', () => {
  const byTopic = Array.from({ length: 7 }, (_, i) => ({
    topic: `t${i}`,
    failures: i + 1,
  }));
  const report = diagnoseBusHealth(
    baseInput({ lineageCycleRejections: { total: 28, byTopic } }),
  );
  const result = check(report, 'lineage-cycle-rejections');
  assert.equal(result.status, 'warn');
  assert.ok(result.detail.includes('(showing 5 of 7 topic(s))'));
  assert.ok(result.detail.includes('topic "t6": 7 rejection(s)'));
  assert.ok(result.detail.includes('topic "t2": 3 rejection(s)'));
  assert.ok(!result.detail.includes('"t1"'));
  assert.ok(!result.detail.includes('"t0"'));
});

test('a single rejection already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(
    baseInput({
      lineageCycleRejections: { total: 1, byTopic: [{ topic: 't', failures: 1 }] },
    }),
  );
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'lineage-cycle-rejections').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({
      lineageCycleRejections: {
        total: 1_000_000,
        byTopic: [{ topic: 't', failures: 1_000_000 }],
      },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'lineage-cycle-rejections').status, 'warn');
});

test('the check sits after project-errors in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 28);
  assert.equal(
    names.indexOf('lineage-cycle-rejections'),
    names.indexOf('project-errors') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('lineage-cycle-rejections') + 1,
  );
});

test('bus integration: a forwarding loop counts into the doctor, counts only', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('x', (m) => received.push(m.payload));
    assert.equal(bus.getStats().lineageCycleRejections, 0);
    assert.equal(check(bus.exportBusHealth(), 'lineage-cycle-rejections').status, 'pass');

    assert.equal(bus.publish('x', { token: 'hunter2-payload' }, { lineage: looping }), 0);
    assert.deepEqual(received, []);
    assert.equal(bus.getStats().lineageCycleRejections, 1);
    const row = bus.getStats().topics.find((t) => t.topic === 'x');
    assert.ok(row !== undefined);
    assert.equal(row.lineageCycleRejections, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'lineage-cycle-rejections');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^lineage cycle rejections since start: 1 /);
    assert.ok(result.detail.includes('topic "x": 1 rejection(s)'));
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.lineageCycleRejections$/);
  } finally {
    await bus.close();
  }
});

test('bus integration: cycle and depth verdicts both count, worst topic first', async () => {
  const bus = new EventBus({ maxLineageHops: 2 });
  try {
    bus.subscribe('x', () => {});
    bus.subscribe('deep', () => {});
    // Cycle verdict on x.
    assert.equal(bus.publish('x', {}, { lineage: looping }), 0);
    // Depth verdict on deep: two hops already reach the cap of 2.
    const deepLineage = {
      originTopic: 'h0',
      hops: [
        { topic: 'h0', at: 1 },
        { topic: 'h1', at: 2 },
      ],
    };
    assert.equal(bus.publish('deep', {}, { lineage: deepLineage }), 0);
    assert.equal(bus.publish('deep', {}, { lineage: deepLineage }), 0);
    assert.equal(bus.getStats().lineageCycleRejections, 3);

    const result = check(bus.exportBusHealth(), 'lineage-cycle-rejections');
    assert.equal(result.status, 'warn');
    assert.ok(result.detail.includes('topic "deep": 2 rejection(s)'));
    assert.ok(result.detail.includes('topic "x": 1 rejection(s)'));
    assert.ok(
      result.detail.indexOf('"deep"') < result.detail.indexOf('"x"'),
      'worst topic first',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: an admitted publish does not trigger the check', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('orders.created', (m) => received.push(m.payload));
    assert.equal(
      bus.publish(
        'orders.created',
        { id: 1 },
        { lineage: { originTopic: 'orders.created', hops: [] } },
      ),
      1,
    );
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(received, [{ id: 1 }]);
    assert.equal(bus.getStats().lineageCycleRejections, 0);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'healthy');
    assert.equal(
      check(report, 'lineage-cycle-rejections').detail,
      'no lineage cycle rejections: 0 publish(es) refused for a lineage cycle or hop-depth limit since start',
    );
  } finally {
    await bus.close();
  }
});
