/**
 * Doctor `stream-join-emit-errors` check (EB-735): a
 * dual-stream join's derived-message emission
 * throwing is error-isolated — `emitJoined` counts
 * `joined` first, then emits through the bus publish
 * pipeline — yet before EB-735 the throw was
 * swallowed uncounted, so a publish-side rejection of
 * the derived `outputTopic` message silently drops a
 * paired combined message while `joined` already
 * includes it and the health report stays healthy.
 * Distinct from `stream-join-key-errors` (EB-727),
 * where a key-function throw skips the arrival before
 * it enters the join and `joined` is not counted:
 * here the pair completed. Cumulative while the join
 * lives: total > 0 warns, never fails; clears only
 * when `leaveJoin` removes the join. Empty/all-zero
 * passes; absent passes (old snapshot). Read-only:
 * joined-first counting and error-isolation are
 * unchanged (no retry, no buffer rollback).
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { StreamJoinEngine, type StreamJoinOutput } from '../src/streamjoin.ts';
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

const PASS_DETAIL =
  'no stream-join emit errors: 0 paired join(s) whose derived outputTopic publish threw across the live join(s) in this snapshot';

/** Direct engine whose emitJoin throws for the given join ids. */
function engineThrowingFor(throwFor: Set<string>, delivered: StreamJoinOutput[]) {
  let now = 1_000;
  let seq = 0;
  const engine = new StreamJoinEngine({
    now: () => now,
    compile: (p: string) => new RegExp(`^${p.replace(/\./g, '\\.').replace(/\*/g, '.*')}$`),
    emitJoin: (joinId, _outputTopic, output) => {
      if (throwFor.has(joinId)) throw new Error('derived publish rejected');
      delivered.push(output);
    },
  });
  return {
    engine,
    observe(topic: string, orderId: string) {
      now += 1;
      seq += 1;
      engine.observe({ topic, seq, payload: { orderId } } as never);
    },
  };
}

const keyOf = (msg: { payload: unknown }) =>
  (msg.payload as { orderId?: string }).orderId;

/** Assemble-shaped summary from an engine's snapshot, as bus.ts wires it. */
function summaryOf(engine: StreamJoinEngine) {
  const rows = engine
    .snapshot()
    .filter((j) => j.emitErrors > 0)
    .map((j) => ({ joinId: j.joinId, emitErrors: j.emitErrors }));
  return { total: rows.reduce((sum, r) => sum + r.emitErrors, 0), rows };
}

test('absent, empty and all-zero summaries pass, including via assemble on a live bus', () => {
  const absent = diagnoseBusHealth(baseInput());
  assert.equal(absent.status, 'healthy');
  const absentCheck = check(absent, 'stream-join-emit-errors');
  assert.equal(absentCheck.status, 'pass');
  assert.equal(
    absentCheck.detail,
    'no stream-join emit errors: no stream-join-emit-errors summary in this snapshot (the snapshot predates EB-735)',
  );
  assert.equal(absentCheck.suggestion, 'none');

  for (const summary of [
    { total: 0, rows: [] },
    {
      total: 0,
      rows: [
        { joinId: 'join-a', emitErrors: 0 },
        { joinId: 'join-b', emitErrors: 0 },
      ],
    },
  ]) {
    const report = diagnoseBusHealth(baseInput({ streamJoinEmitErrors: summary }));
    assert.equal(report.status, 'healthy');
    const result = check(report, 'stream-join-emit-errors');
    assert.equal(result.status, 'pass');
    assert.equal(result.detail, PASS_DETAIL);
    assert.equal(result.suggestion, 'none');
  }

  // No join engine at all: assemble wires empty rows.
  const bus = new EventBus();
  const live = check(bus.exportBusHealth(), 'stream-join-emit-errors');
  assert.equal(live.status, 'pass');
  assert.equal(live.detail, PASS_DETAIL);
});

test('constructed errored rows warn degraded with total and row detail; huge totals still only warn', () => {
  const report = diagnoseBusHealth(
    baseInput({
      streamJoinEmitErrors: {
        total: 5,
        rows: [
          { joinId: 'join-a', emitErrors: 2 },
          { joinId: 'join-b', emitErrors: 0 },
          { joinId: 'join-c', emitErrors: 3 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'stream-join-emit-errors');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '5 stream-join emit error(s) across 2 join(s): join-a: 2 emit error(s); join-c: 3 emit error(s); each throw error-isolates after the pair already matched and joined was already counted, so the derived message never landed on the bus and downstream subscribers silently miss combined messages that getStats().joins joined counts claim — distinct from stream-join-key-errors, where a key function throw skips the arrival before it enters the join and joined is not counted; the count accumulates while the join lives and does not fall back when publishing heals, and it clears only when leaveJoin removes the join row',
  );
  assert.equal(
    result.suggestion,
    'check why publishing the derived message to the join outputTopic is being rejected (admission, quota or payload surface) and fix that rejection; confirm via getStats().joins that emitErrors stops growing — the existing count stays until the join is removed with leaveJoin',
  );
  assert.ok(!result.detail.includes('join-b'), 'zero-error rows are not listed');
  for (const c of report.checks) {
    if (c.name !== 'stream-join-emit-errors') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(
    baseInput({
      streamJoinEmitErrors: { total: 5_000_000, rows: [{ joinId: 'join-a', emitErrors: 5_000_000 }] },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'stream-join-emit-errors').status, 'warn');
});

test('a directly constructed engine with a throwing emitJoin counts exactly, joined counted, nothing delivered', () => {
  const delivered: StreamJoinOutput[] = [];
  const { engine, observe } = engineThrowingFor(new Set(['boom']), delivered);
  engine.define(
    { left: 'orders.*', right: 'payments.*' },
    { id: 'boom', on: keyOf, windowMs: 60_000, how: 'inner', outputTopic: 'joined' },
  );
  observe('orders.created', 'o1');
  observe('payments.done', 'o1');
  observe('orders.created', 'o2');
  observe('payments.done', 'o2');
  const snap = engine.snapshot();
  assert.equal(snap.length, 1);
  // Joined-first counting is unchanged: both pairs count,
  // yet no derived message was ever delivered.
  assert.equal(snap[0].joined, 2);
  assert.equal(snap[0].emitErrors, 2);
  assert.equal(snap[0].keyErrors, 0);
  assert.equal(delivered.length, 0);

  const report = diagnoseBusHealth(baseInput({ streamJoinEmitErrors: summaryOf(engine) }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'stream-join-emit-errors');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^2 stream-join emit error\(s\) across 1 join\(s\): boom: 2 emit error\(s\);/);
  // The key-function surface is clean: the sibling check has nothing to grade.
  assert.equal(check(report, 'stream-join-key-errors').status, 'pass');
});

test('multiple joins list only the one whose emission fails', () => {
  const delivered: StreamJoinOutput[] = [];
  const { engine, observe } = engineThrowingFor(new Set(['broken-join']), delivered);
  engine.define(
    { left: 'orders.*', right: 'payments.*' },
    { id: 'healthy-join', on: keyOf, windowMs: 60_000, how: 'inner', outputTopic: 'joined' },
  );
  engine.define(
    { left: 'shipments.*', right: 'invoices.*' },
    { id: 'broken-join', on: keyOf, windowMs: 60_000, how: 'inner', outputTopic: 'joined-2' },
  );
  observe('orders.created', 'o1');
  observe('payments.done', 'o1');
  observe('shipments.sent', 'o1');
  observe('invoices.issued', 'o1');
  const snap = engine.snapshot();
  assert.equal(snap.find((j) => j.joinId === 'healthy-join')!.emitErrors, 0);
  assert.equal(snap.find((j) => j.joinId === 'broken-join')!.emitErrors, 1);
  assert.equal(delivered.length, 1);
  assert.equal(delivered[0].joinId, 'healthy-join');

  const report = diagnoseBusHealth(baseInput({ streamJoinEmitErrors: summaryOf(engine) }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'stream-join-emit-errors');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^1 stream-join emit error\(s\) across 1 join\(s\): broken-join: 1 emit error\(s\);/,
  );
  assert.ok(!result.detail.includes('healthy-join'));
});

test('more than five errored joins truncate the listing with an overflow count', () => {
  const rows = Array.from({ length: 7 }, (_, i) => ({
    joinId: `join-${i}`,
    emitErrors: i + 1,
  }));
  const report = diagnoseBusHealth(baseInput({ streamJoinEmitErrors: { total: 28, rows } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'stream-join-emit-errors');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^28 stream-join emit error\(s\) across 7 join\(s\): join-0: 1 emit error\(s\); join-1: 2 emit error\(s\); join-2: 3 emit error\(s\); join-3: 4 emit error\(s\); join-4: 5 emit error\(s\); and 2 more join\(s\) with emit errors;/,
  );
  assert.ok(!result.detail.includes('join-5'));
  assert.ok(!result.detail.includes('join-6'));
});

test('the warning is cumulative while the join lives and clears only on remove', () => {
  const delivered: StreamJoinOutput[] = [];
  const throwFor = new Set(['recon']);
  const { engine, observe } = engineThrowingFor(throwFor, delivered);
  engine.define(
    { left: 'orders.*', right: 'payments.*' },
    { id: 'recon', on: keyOf, windowMs: 60_000, how: 'inner', outputTopic: 'joined' },
  );
  observe('orders.created', 'o1');
  observe('payments.done', 'o1');
  assert.equal(engine.snapshot()[0].emitErrors, 1);
  assert.equal(
    check(diagnoseBusHealth(baseInput({ streamJoinEmitErrors: summaryOf(engine) })), 'stream-join-emit-errors')
      .status,
    'warn',
  );

  // Publishing heals and the pair delivers, but the cumulative
  // count does not fall back.
  throwFor.delete('recon');
  observe('orders.created', 'o2');
  observe('payments.done', 'o2');
  assert.equal(engine.snapshot()[0].joined, 2);
  assert.equal(engine.snapshot()[0].emitErrors, 1);
  assert.equal(delivered.length, 1);
  assert.equal(
    check(diagnoseBusHealth(baseInput({ streamJoinEmitErrors: summaryOf(engine) })), 'stream-join-emit-errors')
      .status,
    'warn',
  );

  assert.equal(engine.remove('recon'), true);
  assert.deepEqual(engine.snapshot(), []);
  const result = check(
    diagnoseBusHealth(baseInput({ streamJoinEmitErrors: summaryOf(engine) })),
    'stream-join-emit-errors',
  );
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, PASS_DETAIL);
});

test('a real bus pairing emits cleanly: emitErrors stays zero and health is not degraded', async () => {
  const bus = new EventBus();
  const seen: unknown[] = [];
  bus.subscribe('joined', (msg) => seen.push(msg.payload));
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
  assert.equal(seen.length, 1);
  assert.equal(bus.getStats().joins![0].joined, 1);
  assert.equal(bus.getStats().joins![0].emitErrors, 0);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'healthy');
  const result = check(report, 'stream-join-emit-errors');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, PASS_DETAIL);
});

test('the check sits last, after cep-emit-errors, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 82);
  assert.equal(names.indexOf('stream-join-emit-errors'), names.indexOf('cep-emit-errors') + 1);
  assert.equal(names[names.length - 1], 'stream-join-emit-errors');
});
