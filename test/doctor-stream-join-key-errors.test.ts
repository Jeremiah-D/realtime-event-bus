/**
 * Doctor `stream-join-key-errors` check (EB-727):
 * a dual-stream join's `on` key function throwing is
 * error-isolated — the arrival is skipped and counted
 * in the per-join `keyErrors` row exposed via
 * `getStats().joins` — yet the doctor never graded
 * it, so a payload-shape change breaking the key
 * function silently shrinks combined output while the
 * health report stays healthy. Distinct from
 * `stream-join-dropped` (EB-695), which grades
 * late/evicted timing-and-buffer drops. Cumulative
 * while the join lives: total > 0 warns, never
 * fails, and clears only when `leaveJoin` removes
 * the row. Empty/all-zero passes; absent passes (old
 * snapshot). Read-only: join window, eviction and
 * error-isolation semantics are unchanged.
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
const flush = () => new Promise<void>((resolve) => setTimeout(resolve, 20));

test('an absent field passes (pre-EB-727 snapshot)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'stream-join-key-errors');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no stream-join key errors: no stream-join-key-errors summary in this snapshot (the snapshot predates EB-727)',
  );
  assert.equal(result.suggestion, 'none');
});

test('empty and all-zero rows pass with exact detail, including via assemble on a live bus', async () => {
  const passDetail =
    'no stream-join key errors: 0 arrival(s) skipped because a dual-stream join key function threw across the live join(s) in this snapshot';
  for (const summary of [
    { total: 0, rows: [] },
    {
      total: 0,
      rows: [
        { joinId: 'join-a', keyErrors: 0 },
        { joinId: 'join-b', keyErrors: 0 },
      ],
    },
  ]) {
    const report = diagnoseBusHealth(baseInput({ streamJoinKeyErrors: summary }));
    assert.equal(report.status, 'healthy');
    const result = check(report, 'stream-join-key-errors');
    assert.equal(result.status, 'pass');
    assert.equal(result.detail, passDetail);
    assert.equal(result.suggestion, 'none');
  }

  const bus = new EventBus();
  const live = check(bus.exportBusHealth(), 'stream-join-key-errors');
  assert.equal(live.status, 'pass');
  assert.equal(live.detail, passDetail);

  // A healthy join that matches cleanly also passes via assemble.
  bus.joinTopics(
    { left: 'orders.*', right: 'payments.*' },
    {
      id: 'recon',
      on: (msg) => (msg.payload as { orderId?: string }).orderId,
      windowMs: 60_000,
      how: 'inner',
      outputTopic: 'joined',
    },
  );
  bus.publish('orders.created', { orderId: 'o1' });
  bus.publish('payments.done', { orderId: 'o1' });
  await flush();
  assert.equal(bus.getStats().joins![0].keyErrors, 0);
  assert.equal(check(bus.exportBusHealth(), 'stream-join-key-errors').status, 'pass');
});

test('constructed errored rows warn degraded with total and row detail; huge totals still only warn', () => {
  const report = diagnoseBusHealth(
    baseInput({
      streamJoinKeyErrors: {
        total: 5,
        rows: [
          { joinId: 'join-a', keyErrors: 2 },
          { joinId: 'join-b', keyErrors: 0 },
          { joinId: 'join-c', keyErrors: 3 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'stream-join-key-errors');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '5 stream-join key error(s) across 2 join(s): join-a: 2 key error(s); join-c: 3 key error(s); each throw error-isolates and skips that arrival, so combined messages are silently fewer than the two input streams imply — distinct from stream-join-dropped, which grades late/evicted timing-and-buffer drops where the arrival did get a key; the count accumulates while the join lives and does not fall back when payloads heal, clearing only when leaveJoin removes the join row',
  );
  assert.equal(
    result.suggestion,
    "check the join's on key function against the current payload shape on both sides (a renamed or newly-optional field it dereferences is the usual cause) and make it total over the shapes producers actually send; confirm via getStats().joins that keyErrors stops growing — the existing count stays until the join is removed with leaveJoin",
  );
  assert.ok(!result.detail.includes('join-b'), 'zero-error rows are not listed');
  for (const c of report.checks) {
    if (c.name !== 'stream-join-key-errors') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(
    baseInput({
      streamJoinKeyErrors: { total: 5_000_000, rows: [{ joinId: 'join-a', keyErrors: 5_000_000 }] },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'stream-join-key-errors').status, 'warn');
});

test('a real throwing key function degrades via assemble, while stream-join-dropped stays pass', async () => {
  const bus = new EventBus();
  const out: unknown[] = [];
  bus.subscribe('joined', (msg) => out.push(msg.payload));
  bus.joinTopics(
    { left: 'orders.*', right: 'payments.*' },
    {
      id: 'recon',
      on: () => {
        throw new Error('bad key');
      },
      windowMs: 60_000,
      how: 'inner',
      outputTopic: 'joined',
    },
  );
  bus.publish('orders.created', { orderId: 'o1' });
  bus.publish('payments.done', { orderId: 'o1' });
  await flush();
  assert.equal(out.length, 0);
  assert.equal(bus.getStats().joins![0].keyErrors, 2);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'stream-join-key-errors');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^2 stream-join key error\(s\) across 1 join\(s\): recon: 2 key error\(s\);/,
  );
  // Nothing arrived late or was evicted: the timing/buffer
  // drop check has nothing to grade.
  assert.equal(check(report, 'stream-join-dropped').status, 'pass');
});

test('multiple joins list only the throwing one via assemble', async () => {
  const bus = new EventBus();
  bus.joinTopics(
    { left: 'orders.*', right: 'payments.*' },
    {
      id: 'healthy-join',
      on: (msg) => (msg.payload as { orderId?: string }).orderId,
      windowMs: 60_000,
      how: 'inner',
      outputTopic: 'joined',
    },
  );
  bus.joinTopics(
    { left: 'shipments.*', right: 'invoices.*' },
    {
      id: 'broken-join',
      on: () => {
        throw new Error('bad key');
      },
      windowMs: 60_000,
      how: 'inner',
      outputTopic: 'joined-2',
    },
  );
  bus.publish('orders.created', { orderId: 'o1' });
  bus.publish('payments.done', { orderId: 'o1' });
  bus.publish('shipments.sent', { orderId: 'o1' });
  await flush();
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'stream-join-key-errors');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^1 stream-join key error\(s\) across 1 join\(s\): broken-join: 1 key error\(s\);/,
  );
  assert.ok(!result.detail.includes('healthy-join'));
});

test('more than five errored joins truncate the listing with an overflow count', () => {
  const rows = Array.from({ length: 7 }, (_, i) => ({
    joinId: `join-${i}`,
    keyErrors: i + 1,
  }));
  const report = diagnoseBusHealth(
    baseInput({ streamJoinKeyErrors: { total: 28, rows } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'stream-join-key-errors');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^28 stream-join key error\(s\) across 7 join\(s\): join-0: 1 key error\(s\); join-1: 2 key error\(s\); join-2: 3 key error\(s\); join-3: 4 key error\(s\); join-4: 5 key error\(s\); and 2 more join\(s\) with key errors;/,
  );
  assert.ok(!result.detail.includes('join-5'));
  assert.ok(!result.detail.includes('join-6'));
});

test('the warning is cumulative while the join lives and clears only on leaveJoin', async () => {
  const bus = new EventBus();
  const id = bus.joinTopics(
    { left: 'orders.*', right: 'payments.*' },
    {
      id: 'recon',
      on: (msg) => {
        const payload = msg.payload as { orderId?: string };
        if (payload.orderId === undefined) throw new Error('missing orderId');
        return payload.orderId;
      },
      windowMs: 60_000,
      how: 'inner',
      outputTopic: 'joined',
    },
  );
  bus.publish('orders.created', { note: 'shape changed' });
  await flush();
  assert.equal(check(bus.exportBusHealth(), 'stream-join-key-errors').status, 'warn');

  // Payloads heal and the join matches again, but the
  // cumulative count does not fall back.
  bus.publish('orders.created', { orderId: 'o1' });
  bus.publish('payments.done', { orderId: 'o1' });
  await flush();
  assert.equal(bus.getStats().joins![0].joined, 1);
  assert.equal(bus.getStats().joins![0].keyErrors, 1);
  assert.equal(check(bus.exportBusHealth(), 'stream-join-key-errors').status, 'warn');

  assert.equal(bus.leaveJoin(id), true);
  const result = check(bus.exportBusHealth(), 'stream-join-key-errors');
  assert.equal(result.status, 'pass');
  assert.match(result.detail, /^no stream-join key errors: 0 arrival\(s\)/);
});

test('the check sits last, after rate-limited-waiting, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 82);
  assert.equal(
    names.indexOf('stream-join-key-errors'),
    names.indexOf('rate-limited-waiting') + 1,
  );
  assert.equal(names[names.length - 1], 'stream-join-emit-errors');
});
