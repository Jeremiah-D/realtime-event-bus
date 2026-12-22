/**
 * Doctor `causal-buffer-dropped` check (EB-680): a causal
 * (happens-before) subscriber holds early arrivals in a bounded
 * per-source reorder buffer (`causal.maxBufferPerSource`). When a
 * dependency never arrives the buffer fills and the oldest wait is
 * dropped drop-oldest, the expectation advancing past it — the
 * stream keeps moving, but ordering was given up for that message.
 * The cumulative counter (`getStats().causalBuffer.droppedMessages`)
 * never reached the doctor, and no other check grades the causal
 * gate, so once the buffer drained `exportBusHealth()` reported
 * healthy again with no trace. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679): any
 * total above zero warns, never auto-clears, no threshold, never
 * fails. The live depth is context only and never grades.
 * Read-only: buffer bound and drop policy are unchanged.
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

test('an old snapshot without the field passes (absent means pre-EB-680)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'causal-buffer-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no causal-buffer drops: no counters in this snapshot (it predates EB-680; live stats always carry them, zero when no causal message has been dropped from a full reorder buffer)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero drops pass with exact detail, depth shown as context', () => {
  const report = diagnoseBusHealth(
    baseInput({ causalBufferDropped: { total: 0, depth: 4 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'causal-buffer-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no causal-buffer drops: 0 causal message(s) dropped from a full per-source reorder buffer (maxBufferPerSource) since start; 4 message(s) currently buffered awaiting dependencies',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative drops warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ causalBufferDropped: { total: 3, depth: 1 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'causal-buffer-dropped');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'causal-buffer drops since start: 3 causal message(s) dropped from a full per-source reorder buffer (maxBufferPerSource) — the oldest waits were abandoned and the expectation advanced past them, so happens-before order was given up for those messages and draining the buffer does not clear this counter; 1 message(s) currently buffered awaiting dependencies',
  );
  assert.equal(
    result.suggestion,
    'inspect the causal sources whose dependencies never arrive (a stalled or lossy producer leaves gaps the buffer must abandon), and raise causal.maxBufferPerSource if the drops are unintended; the counter is cumulative and does not auto-clear — and compare getStats().causalBuffer.droppedMessages',
  );
  for (const c of report.checks) {
    if (c.name !== 'causal-buffer-dropped') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single drop already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ causalBufferDropped: { total: 1 } }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'causal-buffer-dropped').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ causalBufferDropped: { total: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'causal-buffer-dropped').status, 'warn');
});

test('depth alone never grades: deep buffer with zero drops passes', () => {
  const deep = diagnoseBusHealth(
    baseInput({ causalBufferDropped: { total: 0, depth: 999 } }),
  );
  assert.equal(deep.status, 'healthy');
  assert.equal(check(deep, 'causal-buffer-dropped').status, 'pass');
  // And a drained buffer does not soften a cumulative warn.
  const drained = diagnoseBusHealth(
    baseInput({ causalBufferDropped: { total: 2, depth: 0 } }),
  );
  assert.equal(check(drained, 'causal-buffer-dropped').status, 'warn');
});

test('the check sits after pressure-shed in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 40);
  assert.equal(
    names.indexOf('causal-buffer-dropped'),
    names.indexOf('pressure-shed') + 1,
  );
  assert.equal(
    names.indexOf('barrier-overflowed'),
    names.indexOf('causal-buffer-dropped') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('delayed-capacity-rejected') + 1,
  );
});

test('bus integration: a real buffer drop warns and matches getStats, count only', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe(
      't',
      (m) => {
        received.push(m.payload);
      },
      { causal: { maxBufferPerSource: 2 } },
    );
    assert.equal(check(bus.exportBusHealth(), 'causal-buffer-dropped').status, 'pass');
    // Clocks 1 and 2 buffer awaiting clock 0; clock 3 overflows the
    // bound of 2, so the oldest wait (clock 1) is dropped and the
    // expectation advances past it, releasing 2 and 3.
    bus.publish('t', { data: 'hunter2-payload' }, { causal: { source: 's', clock: 1 } });
    bus.publish('t', 'c2', { causal: { source: 's', clock: 2 } });
    bus.publish('t', 'c3', { causal: { source: 's', clock: 3 } });
    assert.equal(bus.getStats().causalBuffer.droppedMessages, 1);
    assert.equal(bus.getStats().causalBuffer.depth, 0);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'causal-buffer-dropped');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^causal-buffer drops since start: 1 /);
    assert.match(result.detail, /0 message\(s\) currently buffered/);
    assert.ok(!result.detail.includes('hunter2-payload'));
    assert.ok(!result.suggestion.includes('hunter2-payload'));
    assert.match(result.suggestion, /getStats\(\)\.causalBuffer\.droppedMessages$/);
    await flush();
    assert.deepEqual(received, ['c2', 'c3']);
  } finally {
    await bus.close();
  }
});

test('bus integration: no causal subscriber, and in-order causal, never warn', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('plain', (m) => received.push(m.payload));
    bus.subscribe('ordered', (m) => received.push(m.payload), { causal: true });
    for (let clock = 0; clock < 5; clock++) {
      bus.publish('ordered', clock, { causal: { source: 's', clock } });
    }
    bus.publish('plain', 'x');
    await flush();
    assert.equal(bus.getStats().causalBuffer.droppedMessages, 0);
    const result = check(bus.exportBusHealth(), 'causal-buffer-dropped');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no causal-buffer drops: 0 causal message(s) dropped from a full per-source reorder buffer (maxBufferPerSource) since start; 0 message(s) currently buffered awaiting dependencies',
    );
  } finally {
    await bus.close();
  }
});
