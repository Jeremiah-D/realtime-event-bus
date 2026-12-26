/**
 * Doctor `stream-join-dropped` check (EB-695): a dual-stream
 * join (`joinTopics`, EB-187) drops arrivals older than
 * `now - windowMs` (counted `joinLate`) and evicts the oldest
 * buffered entry when a hot key fills its per-key buffer
 * (`maxBufferedPerKey`, counted `joinEvicted`). The cumulative
 * `getStats().totalStreamJoinLate` / `.totalStreamJoinEvicted`
 * held both totals, but no check graded them: timing drift
 * between the join sides or a hot key outrunning its buffer
 * leaves combined messages silently fewer than the inputs
 * imply while `exportBusHealth()` reported healthy. Cumulative
 * warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694):
 * either total above zero warns, never auto-clears, no
 * threshold, never fails. Read-only: join window, eviction,
 * and matching semantics are unchanged,
 * `totalStreamJoinMatches` is not graded, and join ids, keys,
 * topic names, and payloads never enter the report.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, type BusMessage } from '../src/bus.ts';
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

test('an old snapshot without the field passes (absent means pre-EB-695)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'stream-join-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no stream-join drops: no counters in this snapshot (it predates EB-695; live stats always carry them, zero when no join arrival was ever dropped late or evicted from a per-key buffer)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero late and zero evicted passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ streamJoinDropped: { lateTotal: 0, evictedTotal: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'stream-join-dropped');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no stream-join drops: 0 arrival(s) dropped by a dual-stream join since start (late 0, evicted 0)',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative late and evicted drops warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ streamJoinDropped: { lateTotal: 2, evictedTotal: 3 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'stream-join-dropped');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'stream-join drops since start: 5 arrival(s) never produced a combined message (late 2, evicted 3) — a late arrival lands after its whole join window has been swept and an evicted entry is pushed out of a full per-key buffer before its peer arrives, so combined messages are silently fewer than the two input streams imply, and the counters do not auto-clear when the sides resync',
  );
  assert.equal(
    result.suggestion,
    'check the two join sides for timing drift and widen windowMs if the late drops are unintended, and raise maxBufferedPerKey (or shed the hot key upstream) if the evicted drops are unintended; the counters are cumulative and do not auto-clear — and compare getStats().totalStreamJoinLate and getStats().totalStreamJoinEvicted',
  );
  for (const c of report.checks) {
    if (c.name !== 'stream-join-dropped') assert.equal(c.status, 'pass', c.name);
  }
});

test('either lane alone already warns', () => {
  const lateOnly = diagnoseBusHealth(
    baseInput({ streamJoinDropped: { lateTotal: 1, evictedTotal: 0 } }),
  );
  assert.equal(lateOnly.status, 'degraded');
  assert.equal(check(lateOnly, 'stream-join-dropped').status, 'warn');
  assert.match(
    check(lateOnly, 'stream-join-dropped').detail,
    /^stream-join drops since start: 1 arrival\(s\) .*\(late 1, evicted 0\)/,
  );
  const evictedOnly = diagnoseBusHealth(
    baseInput({ streamJoinDropped: { lateTotal: 0, evictedTotal: 1 } }),
  );
  assert.equal(evictedOnly.status, 'degraded');
  assert.equal(check(evictedOnly, 'stream-join-dropped').status, 'warn');
  assert.match(
    check(evictedOnly, 'stream-join-dropped').detail,
    /^stream-join drops since start: 1 arrival\(s\) .*\(late 0, evicted 1\)/,
  );
});

test('huge counts still only warn (no threshold, never fail)', () => {
  const huge = diagnoseBusHealth(
    baseInput({ streamJoinDropped: { lateTotal: 1_000_000, evictedTotal: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'stream-join-dropped').status, 'warn');
});

test('coexists with late-messages without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      streamJoinDropped: { lateTotal: 1, evictedTotal: 0 },
      lateMessages: { total: 2 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'stream-join-dropped').status, 'warn');
  assert.equal(check(report, 'late-messages').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      streamJoinDropped: { lateTotal: 0, evictedTotal: 0 },
      lateMessages: { total: 0 },
    }),
  );
  assert.equal(check(clean, 'stream-join-dropped').status, 'pass');
  assert.equal(check(clean, 'late-messages').status, 'pass');
});

test('the check sits after late-messages in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 62);
  assert.equal(
    names.indexOf('stream-join-dropped'),
    names.indexOf('late-messages') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('stream-join-dropped') + 14,
  );
});

test('bus integration: real late and evicted drops warn, match getStats, counts only, and do not auto-clear', async () => {
  const clock = { nowMs: 1_000_000, now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now });
  try {
    const joined: unknown[] = [];
    bus.subscribe('hunter2-joined', (msg) => joined.push(msg.payload));
    const keyOf = (msg: BusMessage) =>
      (msg.payload as { orderId?: string }).orderId;
    bus.joinTopics(
      { left: 'hunter2-orders.*', right: 'hunter2-payments.*' },
      {
        id: 'hunter2-join',
        on: keyOf,
        windowMs: 500,
        how: 'inner',
        outputTopic: 'hunter2-joined',
        maxBufferedPerKey: 2,
      },
    );
    const before = check(bus.exportBusHealth(), 'stream-join-dropped');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 arrival\(s\)/);

    // A hot key fills its per-key buffer: the third left
    // arrival evicts the oldest buffered entry.
    for (let n = 1; n <= 3; n++) {
      bus.publish(
        'hunter2-orders.created',
        { orderId: 'hunter2-key', marker: `hunter2-payload-${n}` },
        { eventTime: clock.nowMs },
      );
    }
    await flush();
    assert.equal(bus.getStats().totalStreamJoinEvicted, 1);
    assert.equal(bus.getStats().totalStreamJoinLate, 0);

    // The peer side drifts: a right arrival stamped a full
    // window behind now can never match and is dropped late.
    clock.nowMs += 1_000;
    bus.publish(
      'hunter2-payments.done',
      { orderId: 'hunter2-key', marker: 'hunter2-payload-late' },
      { eventTime: clock.nowMs - 1_000 },
    );
    await flush();
    assert.equal(joined.length, 0);
    assert.equal(bus.getStats().totalStreamJoinLate, 1);
    assert.equal(bus.getStats().totalStreamJoinEvicted, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'stream-join-dropped');
    assert.equal(result.status, 'warn');
    assert.match(
      result.detail,
      /^stream-join drops since start: 2 arrival\(s\) .*\(late 1, evicted 1\)/,
    );
    for (const leaked of [
      'hunter2-join',
      'hunter2-key',
      'hunter2-orders',
      'hunter2-payments',
      'hunter2-payload',
    ]) {
      assert.ok(!result.detail.includes(leaked), leaked);
      assert.ok(!result.suggestion.includes(leaked), leaked);
    }
    assert.match(result.suggestion, /windowMs/);
    assert.match(result.suggestion, /maxBufferedPerKey/);
    assert.match(result.suggestion, /getStats\(\)\.totalStreamJoinEvicted$/);

    // The sides resyncing and matching again stops the
    // counters growing but does not clear them.
    bus.publish(
      'hunter2-orders.created',
      { orderId: 'fresh-key' },
      { eventTime: clock.nowMs },
    );
    bus.publish(
      'hunter2-payments.done',
      { orderId: 'fresh-key' },
      { eventTime: clock.nowMs },
    );
    await flush();
    assert.equal(joined.length, 1);
    assert.equal(bus.getStats().totalStreamJoinMatches, 1);
    assert.equal(bus.getStats().totalStreamJoinLate, 1);
    assert.equal(bus.getStats().totalStreamJoinEvicted, 1);
    const after = check(bus.exportBusHealth(), 'stream-join-dropped');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 2 arrival\(s\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: a clean matching join passes as zero', async () => {
  const bus = new EventBus();
  try {
    const joined: unknown[] = [];
    bus.subscribe('joined', (msg) => joined.push(msg.payload));
    bus.joinTopics(
      { left: 'orders.*', right: 'payments.*' },
      {
        on: (msg: BusMessage) =>
          (msg.payload as { orderId?: string }).orderId,
        windowMs: 60_000,
        how: 'inner',
        outputTopic: 'joined',
      },
    );
    bus.publish('orders.created', { orderId: 'o1' });
    bus.publish('payments.done', { orderId: 'o1' });
    await flush();
    assert.equal(joined.length, 1);
    assert.equal(bus.getStats().totalStreamJoinMatches, 1);
    assert.equal(bus.getStats().totalStreamJoinLate, 0);
    assert.equal(bus.getStats().totalStreamJoinEvicted, 0);
    const result = check(bus.exportBusHealth(), 'stream-join-dropped');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no stream-join drops: 0 arrival(s) dropped by a dual-stream join since start (late 0, evicted 0)',
    );
  } finally {
    await bus.close();
  }
});
