/**
 * Doctor `shadow-dropped-messages` check (EB-707): a shadow
 * subscription (EB-63) mirrors production traffic into its
 * own independent backpressure queue for new-handler
 * validation, and a saturated shadow sheds only its own copy
 * per its own drop policy, counted in the cumulative
 * `getStats().shadowDroppedMessages`. EB-696 deliberately
 * excluded it from `subscriber-queue-dropped` to avoid double
 * counting, but nothing graded it either: a shadow queue
 * shedding through a whole validation run left
 * `exportBusHealth()` healthy while the validation sample was
 * systematically missing messages, and once the queue drained
 * no live signal remained. Cumulative family: any total
 * since start warns, never fails, and does not auto-clear
 * when the shadow queues drain. Count only: subscriber ids,
 * topic names, and payloads never enter the report, and the
 * live per-shadow `getStats().shadows` rows are suggestion
 * evidence, not graded themselves. Read-only: shadow
 * backpressure/drop semantics are unchanged and
 * `shadowedMessages` itself is not graded.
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

test('an old snapshot without the field passes (absent means pre-EB-707)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'shadow-dropped-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no shadow-dropped messages: no counters in this snapshot (it predates EB-707; live stats always carry them, zero when no shadow queue ever shed a mirrored copy)',
  );
  assert.equal(result.suggestion, 'none');
});

test('a zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ shadowDroppedMessages: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'shadow-dropped-messages');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no shadow-dropped messages: 0 mirrored message(s) shed by shadow subscriber queues since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('a positive total warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ shadowDroppedMessages: { total: 7 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'shadow-dropped-messages');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'shadow-dropped messages since start: 7 mirrored message(s) shed by shadow subscriber backpressure queues — each is a production-traffic copy a shadow subscriber never received, so the new-handler validation sample is systematically missing those messages; production delivery itself was not lost, subscriber-queue-dropped grades production queue shed separately so the two do not double-count, and the counter does not auto-clear when the shadow queues drain',
  );
  assert.equal(
    result.suggestion,
    'inspect the shadow subscriber(s) behind the saturated mirror queue(s) and raise the shadow queueSize or revisit its dropPolicy (ShadowSubscribeOptions at subscribe time, or the bus default via setDefaultShadow) if the shed is unintended; compare getStats().shadows per-shadow rows (shadowed/dropped) and getStats().shadowDroppedMessages over time — the counter is cumulative and does not auto-clear',
  );
  for (const c of report.checks) {
    if (c.name !== 'shadow-dropped-messages') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single shed already warns; a huge total still only warns, never fails', () => {
  const single = diagnoseBusHealth(baseInput({ shadowDroppedMessages: { total: 1 } }));
  assert.equal(single.status, 'degraded');
  assert.equal(check(single, 'shadow-dropped-messages').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ shadowDroppedMessages: { total: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'shadow-dropped-messages').status, 'warn');
});

test('coexists with subscriber-queue-dropped without double-counting', () => {
  const report = diagnoseBusHealth(
    baseInput({
      shadowDroppedMessages: { total: 3 },
      subscriberQueueDropped: { total: 5, blockedTotal: 2 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'shadow-dropped-messages').status, 'warn');
  assert.match(check(report, 'shadow-dropped-messages').detail, /^shadow-dropped messages since start: 3 /);
  assert.equal(check(report, 'subscriber-queue-dropped').status, 'warn');
  assert.match(check(report, 'subscriber-queue-dropped').detail, /^subscriber-queue drops since start: 5 /);
});

test('the check sits after paused-groups in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 61);
  assert.equal(
    names.indexOf('shadow-dropped-messages'),
    names.indexOf('paused-groups') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('shadow-dropped-messages') + 1,
  );
});

test('bus integration: a saturated shadow queue warns, production unaffected, no auto-clear', async () => {
  const bus = new EventBus();
  const prod: unknown[] = [];
  try {
    bus.subscribe('jobs.secret-pattern', (m) => prod.push(m.payload));
    const before = check(bus.exportBusHealth(), 'shadow-dropped-messages');
    assert.equal(before.status, 'pass');
    assert.equal(
      before.detail,
      'no shadow-dropped messages: 0 mirrored message(s) shed by shadow subscriber queues since start',
    );

    // Shadow queue holds 2 with drop-newest: the third mirrored
    // copy sheds on the shadow side only.
    bus.subscribe('jobs.secret-pattern', () => {}, {
      shadow: { queueSize: 2, dropPolicy: 'drop-newest' },
    });
    bus.publish('jobs.secret-pattern', 'hunter2-payload-1');
    bus.publish('jobs.secret-pattern', 'hunter2-payload-2');
    bus.publish('jobs.secret-pattern', 'hunter2-payload-3');
    await flush();
    assert.deepEqual(prod, [
      'hunter2-payload-1',
      'hunter2-payload-2',
      'hunter2-payload-3',
    ]);
    const stats = bus.getStats();
    assert.equal(stats.shadowDroppedMessages, 1);
    assert.equal(stats.droppedMessages, 0);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'shadow-dropped-messages');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^shadow-dropped messages since start: 1 /);
    assert.match(result.detail, /validation sample is systematically missing/);
    assert.match(result.detail, /production delivery itself was not lost/);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.ok(!result.detail.includes('jobs.secret-pattern'));
    assert.ok(!result.suggestion.includes('jobs.secret-pattern'));
    assert.match(result.suggestion, /queueSize/);
    assert.match(result.suggestion, /dropPolicy/);
    assert.match(result.suggestion, /getStats\(\)\.shadows/);
    assert.match(result.suggestion, /getStats\(\)\.shadowDroppedMessages/);
    // Production queue shed is a different surface and stays pass.
    assert.equal(check(report, 'subscriber-queue-dropped').status, 'pass');

    // The shadow queue has drained, but the cumulative counter
    // does not auto-clear.
    await flush();
    const after = check(bus.exportBusHealth(), 'shadow-dropped-messages');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /^shadow-dropped messages since start: 1 /);
  } finally {
    await bus.close();
  }
});
