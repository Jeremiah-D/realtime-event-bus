/**
 * Doctor `barrier-overflowed` check (EB-681): a barrier (cut-marker)
 * subscriber holds post-cut messages behind an armed barrier,
 * bounded by `maxHeldMessages`. When a new arrival would exceed
 * the bound the gate fails open: everything held is released at
 * once, the barrier disarms, and the cross-topic consistency cut
 * is abandoned (no message lost — only the cut). The cumulative
 * counter (`getStats().barrier.overflowedHolds`) never reached the
 * doctor, and no other check grades the barrier gate, so once the
 * released messages drained `exportBusHealth()` reported healthy
 * again with no trace. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680):
 * any total above zero warns, never auto-clears, no threshold,
 * never fails. Read-only: barrier semantics and the hold bound are
 * unchanged; `droppedBarriers` is graded separately by
 * `barrier-dropped` (EB-699), `heldMessages` is not graded here.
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

test('an old snapshot without the field passes (absent means pre-EB-681)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'barrier-overflowed');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no barrier hold overflows: no counters in this snapshot (it predates EB-681; live stats always carry them, zero when no barrier hold has overflowed its maxHeldMessages bound)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero overflows pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ barrierOverflowed: { total: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'barrier-overflowed');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no barrier hold overflows: 0 barrier hold(s) abandoned by fail-open overflow (maxHeldMessages) since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative overflows warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ barrierOverflowed: { total: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'barrier-overflowed');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'barrier hold overflows since start: 3 barrier hold(s) abandoned by fail-open overflow (maxHeldMessages) — everything held was released at once and the barrier disarmed, so the cross-topic consistency cut was given up and draining the hold does not clear this counter',
  );
  assert.equal(
    result.suggestion,
    'inspect why post-cut messages pile up behind armed barriers (a slow cut drain or a burst after the cut), and raise barrier.maxHeldMessages if the abandoned cuts are unintended; the counter is cumulative and does not auto-clear — and compare getStats().barrier.overflowedHolds',
  );
  for (const c of report.checks) {
    if (c.name !== 'barrier-overflowed') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single overflow already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ barrierOverflowed: { total: 1 } }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'barrier-overflowed').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ barrierOverflowed: { total: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'barrier-overflowed').status, 'warn');
});

test('coexists with dlq-expired without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      barrierOverflowed: { total: 2 },
      dlqExpired: { total: 5 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'barrier-overflowed').status, 'warn');
  assert.equal(check(report, 'dlq-expired').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({ barrierOverflowed: { total: 0 }, dlqExpired: { total: 0 } }),
  );
  assert.equal(check(clean, 'barrier-overflowed').status, 'pass');
  assert.equal(check(clean, 'dlq-expired').status, 'pass');
});

test('the check sits after causal-buffer-dropped in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 53);
  assert.equal(
    names.indexOf('barrier-overflowed'),
    names.indexOf('causal-buffer-dropped') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('publish-rate-limited') + 10,
  );
});

test('bus integration: a real hold overflow warns and matches getStats, count only', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('t', (m) => received.push(m.payload), {
      barrier: { maxHeldMessages: 2 },
    });
    assert.equal(check(bus.exportBusHealth(), 'barrier-overflowed').status, 'pass');
    bus.publish('t', 'cut', { barrier: { epoch: 1 } });
    bus.publish('t', { data: 'hunter2-payload' });
    bus.publish('t', 'm2');
    bus.publish('t', 'm3'); // overflows: fail-open release, gate disarms
    assert.equal(bus.getStats().barrier.overflowedHolds, 1);
    assert.equal(bus.getStats().barrier.heldMessages, 0);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'barrier-overflowed');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^barrier hold overflows since start: 1 /);
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.barrier\.overflowedHolds$/);
    await flush();
    // Fail-open loses the cut, not the data: everything still arrives.
    assert.equal(received.length, 4);
    assert.deepEqual(received.slice(2), ['m2', 'm3']);
  } finally {
    await bus.close();
  }
});

test('bus integration: no barrier subscriber, and a drained cut, never warn', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('plain', (m) => received.push(m.payload));
    bus.subscribe('cut-topic', (m) => received.push(m.payload), { barrier: true });
    bus.publish('plain', 'x');
    bus.publish('cut-topic', 'cut', { barrier: { epoch: 1 } });
    bus.publish('cut-topic', 'm1');
    bus.publish('cut-topic', 'm2');
    await flush();
    assert.equal(bus.getStats().barrier.overflowedHolds, 0);
    assert.equal(bus.getStats().barrier.heldMessages, 0);
    const result = check(bus.exportBusHealth(), 'barrier-overflowed');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no barrier hold overflows: 0 barrier hold(s) abandoned by fail-open overflow (maxHeldMessages) since start',
    );
  } finally {
    await bus.close();
  }
});
