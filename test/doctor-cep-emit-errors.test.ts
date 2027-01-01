/**
 * Doctor `cep-emit-errors` check (EB-733): a CEP
 * match's emission throwing is error-isolated —
 * `complete` counts the match first, then emits
 * through the bus publish pipeline — yet before
 * EB-733 the throw was counted nowhere, so a
 * publish-side rejection of the derived
 * `cep.<patternId>` message silently drops a
 * completed match while `getStats().cep.matches`
 * already includes it and the health report stays
 * healthy. Distinct from `cep-key-errors` (EB-732),
 * where a `keyOf` throw keeps the message out of
 * the pattern and partials do not advance: here the
 * pattern fully matched. Cumulative while the
 * pattern lives: total > 0 warns, never fails;
 * clears only when `clearSequence` removes the
 * pattern. Empty/all-zero passes; absent passes
 * (old snapshot). Read-only: matches-first counting
 * and error-isolation are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { CepEngine, type SequenceMatchEvent } from '../src/cep.ts';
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
  'no CEP emit errors: 0 completed match(es) whose derived cep.<patternId> publish threw across the live pattern(s) in this snapshot';

/** Direct engine whose emitMatch throws for the given pattern ids. */
function engineThrowingFor(throwFor: Set<string>, delivered: SequenceMatchEvent[]) {
  let now = 1_000;
  const engine = new CepEngine({
    now: () => now,
    compile: (p: string) => new RegExp(`^${p.replace(/\./g, '\\.')}$`),
    emitMatch: (patternId, match) => {
      if (throwFor.has(patternId)) throw new Error('derived publish rejected');
      delivered.push(match);
    },
  });
  return {
    engine,
    observe(topic: string, key = 'k') {
      now += 1;
      engine.observe({ topic, seq: now, key, payload: 1 } as never);
    },
  };
}

/** Assemble-shaped summary from an engine's rows, as bus.ts wires it. */
function summaryOf(engine: CepEngine) {
  const rows = engine.emitErrorRows().filter((r) => r.emitErrors > 0);
  return { total: rows.reduce((sum, r) => sum + r.emitErrors, 0), rows };
}

test('absent, empty and all-zero summaries pass, including via assemble on a live bus', () => {
  const absent = diagnoseBusHealth(baseInput());
  assert.equal(absent.status, 'healthy');
  const absentCheck = check(absent, 'cep-emit-errors');
  assert.equal(absentCheck.status, 'pass');
  assert.equal(
    absentCheck.detail,
    'no CEP emit errors: no cep-emit-errors summary in this snapshot (the snapshot predates EB-733)',
  );
  assert.equal(absentCheck.suggestion, 'none');

  for (const summary of [
    { total: 0, rows: [] },
    {
      total: 0,
      rows: [
        { patternId: 'pat-a', emitErrors: 0 },
        { patternId: 'pat-b', emitErrors: 0 },
      ],
    },
  ]) {
    const report = diagnoseBusHealth(baseInput({ cepEmitErrors: summary }));
    assert.equal(report.status, 'healthy');
    const result = check(report, 'cep-emit-errors');
    assert.equal(result.status, 'pass');
    assert.equal(result.detail, PASS_DETAIL);
    assert.equal(result.suggestion, 'none');
  }

  // No CEP engine at all: assemble wires empty rows.
  const bus = new EventBus();
  const live = check(bus.exportBusHealth(), 'cep-emit-errors');
  assert.equal(live.status, 'pass');
  assert.equal(live.detail, PASS_DETAIL);
});

test('constructed errored rows warn degraded with total and row detail; huge totals still only warn', () => {
  const report = diagnoseBusHealth(
    baseInput({
      cepEmitErrors: {
        total: 5,
        rows: [
          { patternId: 'pat-a', emitErrors: 2 },
          { patternId: 'pat-b', emitErrors: 0 },
          { patternId: 'pat-c', emitErrors: 3 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cep-emit-errors');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '5 CEP emit error(s) across 2 pattern(s): pat-a: 2 emit error(s); pat-c: 3 emit error(s); each throw error-isolates after the pattern fully matched and matches was already counted, so the derived cep.<patternId> message never landed on the bus and downstream subscribers silently miss matches that getStats().cep.matches claims — distinct from cep-key-errors, where a keyOf throw keeps the message out of the pattern and partials do not advance; the count accumulates while the pattern lives and does not fall back when publishing heals, and it clears only when clearSequence removes the pattern',
  );
  assert.equal(
    result.suggestion,
    'check why publishing the derived cep.<patternId> message is being rejected (admission, quota or payload surface) and fix that rejection; confirm via getStats().cep.emitErrors that the count stops growing — the existing count stays until the pattern is removed with clearSequence',
  );
  assert.ok(!result.detail.includes('pat-b'), 'zero-error rows are not listed');
  for (const c of report.checks) {
    if (c.name !== 'cep-emit-errors') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(
    baseInput({
      cepEmitErrors: { total: 5_000_000, rows: [{ patternId: 'pat-a', emitErrors: 5_000_000 }] },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'cep-emit-errors').status, 'warn');
});

test('a directly constructed engine with a throwing emitMatch counts exactly, matches counted, nothing delivered', () => {
  const delivered: SequenceMatchEvent[] = [];
  const { engine, observe } = engineThrowingFor(new Set(['boom']), delivered);
  engine.define({
    id: 'boom',
    steps: [{ topic: 'a' }, { topic: 'b' }],
    withinMs: 60_000,
  });
  observe('a');
  observe('b');
  observe('a');
  observe('b');
  const snap = engine.snapshot();
  // Matches-first counting is unchanged: both completions count,
  // yet no derived message was ever delivered.
  assert.equal(snap.matches, 2);
  assert.equal(snap.emitErrors, 2);
  assert.equal(snap.keyErrors, 0);
  assert.equal(delivered.length, 0);
  assert.deepEqual(engine.emitErrorRows(), [{ patternId: 'boom', emitErrors: 2 }]);

  const report = diagnoseBusHealth(baseInput({ cepEmitErrors: summaryOf(engine) }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cep-emit-errors');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^2 CEP emit error\(s\) across 1 pattern\(s\): boom: 2 emit error\(s\);/);
  // The keyOf surface is clean: the sibling check has nothing to grade.
  assert.equal(check(report, 'cep-key-errors').status, 'pass');
});

test('multiple patterns list only the one whose emission fails', () => {
  const delivered: SequenceMatchEvent[] = [];
  const { engine, observe } = engineThrowingFor(new Set(['broken-pattern']), delivered);
  engine.define({
    id: 'healthy-pattern',
    steps: [{ topic: 'a' }, { topic: 'b' }],
    withinMs: 60_000,
  });
  engine.define({
    id: 'broken-pattern',
    steps: [{ topic: 'c' }, { topic: 'd' }],
    withinMs: 60_000,
  });
  observe('a');
  observe('b');
  observe('c');
  observe('d');
  const snap = engine.snapshot();
  assert.equal(snap.matches, 2);
  assert.equal(snap.emitErrors, 1);
  assert.equal(delivered.length, 1);
  assert.equal(delivered[0].patternId, 'healthy-pattern');

  const report = diagnoseBusHealth(baseInput({ cepEmitErrors: summaryOf(engine) }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cep-emit-errors');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^1 CEP emit error\(s\) across 1 pattern\(s\): broken-pattern: 1 emit error\(s\);/,
  );
  assert.ok(!result.detail.includes('healthy-pattern'));
});

test('more than five errored patterns truncate the listing with an overflow count', () => {
  const rows = Array.from({ length: 7 }, (_, i) => ({
    patternId: `pat-${i}`,
    emitErrors: i + 1,
  }));
  const report = diagnoseBusHealth(baseInput({ cepEmitErrors: { total: 28, rows } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cep-emit-errors');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^28 CEP emit error\(s\) across 7 pattern\(s\): pat-0: 1 emit error\(s\); pat-1: 2 emit error\(s\); pat-2: 3 emit error\(s\); pat-3: 4 emit error\(s\); pat-4: 5 emit error\(s\); and 2 more pattern\(s\) with emit errors;/,
  );
  assert.ok(!result.detail.includes('pat-5'));
  assert.ok(!result.detail.includes('pat-6'));
});

test('the warning is cumulative while the pattern lives and clears only on clear', () => {
  const delivered: SequenceMatchEvent[] = [];
  const throwFor = new Set(['recon']);
  const { engine, observe } = engineThrowingFor(throwFor, delivered);
  engine.define({
    id: 'recon',
    steps: [{ topic: 'a' }, { topic: 'b' }],
    withinMs: 60_000,
  });
  observe('a');
  observe('b');
  assert.equal(engine.snapshot().emitErrors, 1);
  assert.equal(
    check(diagnoseBusHealth(baseInput({ cepEmitErrors: summaryOf(engine) })), 'cep-emit-errors')
      .status,
    'warn',
  );

  // Publishing heals and the match delivers, but the cumulative
  // count does not fall back.
  throwFor.delete('recon');
  observe('a');
  observe('b');
  assert.equal(engine.snapshot().matches, 2);
  assert.equal(engine.snapshot().emitErrors, 1);
  assert.equal(delivered.length, 1);
  assert.equal(
    check(diagnoseBusHealth(baseInput({ cepEmitErrors: summaryOf(engine) })), 'cep-emit-errors')
      .status,
    'warn',
  );

  assert.equal(engine.clear('recon'), true);
  assert.equal(engine.snapshot().emitErrors, 0);
  const result = check(
    diagnoseBusHealth(baseInput({ cepEmitErrors: summaryOf(engine) })),
    'cep-emit-errors',
  );
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, PASS_DETAIL);
});

test('a real bus match emits cleanly: emitErrors stays zero and health is not degraded', async () => {
  const bus = new EventBus();
  const seen: unknown[] = [];
  bus.subscribe('cep.**', (msg) => seen.push(msg.payload));
  bus.defineSequence({
    id: 'healthy',
    steps: [{ topic: 'a' }, { topic: 'b' }],
    withinMs: 60_000,
    keyOf: (msg) => (msg.payload as { orderId?: string }).orderId,
  });
  bus.publish('a', { orderId: 'o1' });
  bus.publish('b', { orderId: 'o1' });
  await flush();
  assert.equal(seen.length, 1);
  assert.equal(bus.getStats().cep!.matches, 1);
  assert.equal(bus.getStats().cep!.emitErrors, 0);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'healthy');
  const result = check(report, 'cep-emit-errors');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, PASS_DETAIL);
});

test('the check sits after cep-key-errors, before stream-join-emit-errors, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 82);
  assert.equal(names.indexOf('cep-emit-errors'), names.indexOf('cep-key-errors') + 1);
  assert.equal(names[names.length - 1], 'stream-join-emit-errors');
});
