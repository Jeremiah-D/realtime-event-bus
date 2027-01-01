/**
 * Doctor `cep-key-errors` check (EB-732): a CEP
 * sequence pattern's `keyOf` throwing is
 * error-isolated — the pattern skips the message
 * wholesale and its partials do not advance — yet
 * before EB-732 the throw was counted nowhere, so a
 * payload-shape change breaking the extractor
 * silently shrinks sequence matching, or ends it,
 * while the health report stays healthy. Distinct
 * from `stream-join-key-errors` (EB-727), which
 * grades a dual-stream join's `on` key function.
 * Cumulative while the pattern lives: total > 0
 * warns, never fails; a paused pattern is not
 * observed so its count does not grow; clears only
 * when `clearSequence` removes the pattern. Empty/
 * all-zero passes; absent passes (old snapshot).
 * Read-only: CEP observe, error-isolation and
 * partial-advance semantics are unchanged.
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

const PASS_DETAIL =
  'no CEP key errors: 0 message(s) skipped because a sequence pattern keyOf threw across the live pattern(s) in this snapshot';

test('an absent field passes (pre-EB-732 snapshot)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'cep-key-errors');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no CEP key errors: no cep-key-errors summary in this snapshot (the snapshot predates EB-732)',
  );
  assert.equal(result.suggestion, 'none');
});

test('empty and all-zero rows pass with exact detail, including via assemble on a live bus', async () => {
  for (const summary of [
    { total: 0, rows: [] },
    {
      total: 0,
      rows: [
        { patternId: 'pat-a', keyErrors: 0 },
        { patternId: 'pat-b', keyErrors: 0 },
      ],
    },
  ]) {
    const report = diagnoseBusHealth(baseInput({ cepKeyErrors: summary }));
    assert.equal(report.status, 'healthy');
    const result = check(report, 'cep-key-errors');
    assert.equal(result.status, 'pass');
    assert.equal(result.detail, PASS_DETAIL);
    assert.equal(result.suggestion, 'none');
  }

  // No CEP engine at all: assemble wires empty rows.
  const bus = new EventBus();
  const live = check(bus.exportBusHealth(), 'cep-key-errors');
  assert.equal(live.status, 'pass');
  assert.equal(live.detail, PASS_DETAIL);

  // A healthy pattern that matches cleanly also passes via assemble.
  bus.defineSequence({
    id: 'healthy',
    steps: [{ topic: 'a' }, { topic: 'b' }],
    withinMs: 60_000,
    keyOf: (msg) => (msg.payload as { orderId?: string }).orderId,
  });
  bus.publish('a', { orderId: 'o1' });
  bus.publish('b', { orderId: 'o1' });
  await flush();
  assert.equal(bus.getStats().cep!.matches, 1);
  assert.equal(bus.getStats().cep!.keyErrors, 0);
  assert.equal(check(bus.exportBusHealth(), 'cep-key-errors').status, 'pass');
});

test('constructed errored rows warn degraded with total and row detail; huge totals still only warn', () => {
  const report = diagnoseBusHealth(
    baseInput({
      cepKeyErrors: {
        total: 5,
        rows: [
          { patternId: 'pat-a', keyErrors: 2 },
          { patternId: 'pat-b', keyErrors: 0 },
          { patternId: 'pat-c', keyErrors: 3 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cep-key-errors');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '5 CEP key error(s) across 2 pattern(s): pat-a: 2 key error(s); pat-c: 3 key error(s); each throw error-isolates and the pattern skips that message wholesale — its partials do not advance — so sequence matches are silently fewer, or never complete, than the input topics imply — distinct from stream-join-key-errors, which grades a dual-stream join on key function skipping one arrival; the count accumulates while the pattern lives and does not fall back when payloads heal, a paused pattern is not observed so it does not grow, and it clears only when clearSequence removes the pattern',
  );
  assert.equal(
    result.suggestion,
    "check the pattern's keyOf against the current payload shape (a renamed or newly-optional field it dereferences is the usual cause) and make it total over the shapes producers actually send; confirm via getStats().cep.keyErrors that the count stops growing — the existing count stays until the pattern is removed with clearSequence",
  );
  assert.ok(!result.detail.includes('pat-b'), 'zero-error rows are not listed');
  for (const c of report.checks) {
    if (c.name !== 'cep-key-errors') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(
    baseInput({
      cepKeyErrors: { total: 5_000_000, rows: [{ patternId: 'pat-a', keyErrors: 5_000_000 }] },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'cep-key-errors').status, 'warn');
});

test('a real throwing keyOf degrades via assemble, counted exactly, while stream-join-key-errors stays pass', async () => {
  const bus = new EventBus();
  const seen: unknown[] = [];
  bus.subscribe('cep.**', (msg) => seen.push(msg.payload));
  bus.defineSequence({
    id: 'boom',
    steps: [{ topic: 'a' }, { topic: 'b' }],
    withinMs: 60_000,
    keyOf: () => {
      throw new Error('broken extractor');
    },
  });
  bus.publish('a', 1);
  bus.publish('b', 1);
  await flush();
  assert.equal(seen.length, 0);
  assert.equal(bus.getStats().cep!.matches, 0);
  assert.equal(bus.getStats().cep!.partialMatches, 0);
  assert.equal(bus.getStats().cep!.keyErrors, 2);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cep-key-errors');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^2 CEP key error\(s\) across 1 pattern\(s\): boom: 2 key error\(s\);/);
  // No join exists: the join key-error check has nothing to grade.
  assert.equal(check(report, 'stream-join-key-errors').status, 'pass');
});

test('multiple patterns list only the throwing one via assemble', async () => {
  const bus = new EventBus();
  bus.defineSequence({
    id: 'healthy-pattern',
    steps: [{ topic: 'a' }, { topic: 'b' }],
    withinMs: 60_000,
    keyOf: (msg) => (msg.payload as { orderId?: string }).orderId,
  });
  bus.defineSequence({
    id: 'broken-pattern',
    steps: [{ topic: 'c' }, { topic: 'd' }],
    withinMs: 60_000,
    keyOf: (msg) => {
      const payload = msg.payload as { orderId?: string };
      if (payload.orderId === undefined) throw new Error('missing orderId');
      return payload.orderId;
    },
  });
  bus.publish('a', { orderId: 'o1' });
  bus.publish('b', { orderId: 'o1' });
  bus.publish('c', { note: 'shape changed' });
  await flush();
  // The broken pattern saw all three messages; only the
  // third lacked the field its keyOf dereferences.
  assert.equal(bus.getStats().cep!.keyErrors, 1);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cep-key-errors');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^1 CEP key error\(s\) across 1 pattern\(s\): broken-pattern: 1 key error\(s\);/,
  );
  assert.ok(!result.detail.includes('healthy-pattern'));
});

test('more than five errored patterns truncate the listing with an overflow count', () => {
  const rows = Array.from({ length: 7 }, (_, i) => ({
    patternId: `pat-${i}`,
    keyErrors: i + 1,
  }));
  const report = diagnoseBusHealth(baseInput({ cepKeyErrors: { total: 28, rows } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cep-key-errors');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /^28 CEP key error\(s\) across 7 pattern\(s\): pat-0: 1 key error\(s\); pat-1: 2 key error\(s\); pat-2: 3 key error\(s\); pat-3: 4 key error\(s\); pat-4: 5 key error\(s\); and 2 more pattern\(s\) with key errors;/,
  );
  assert.ok(!result.detail.includes('pat-5'));
  assert.ok(!result.detail.includes('pat-6'));
});

test('a paused pattern is not observed, so its count does not grow until resumed', async () => {
  const bus = new EventBus();
  bus.defineSequence({
    id: 'boom',
    steps: [{ topic: 'a' }, { topic: 'b' }],
    withinMs: 60_000,
    keyOf: () => {
      throw new Error('broken extractor');
    },
  });
  bus.publish('a', 1);
  await flush();
  assert.equal(bus.getStats().cep!.keyErrors, 1);

  bus.setCepSequencePatternPaused('boom', true);
  bus.publish('a', 1);
  bus.publish('b', 1);
  await flush();
  assert.equal(bus.getStats().cep!.keyErrors, 1);
  assert.equal(check(bus.exportBusHealth(), 'cep-key-errors').status, 'warn');

  bus.setCepSequencePatternPaused('boom', false);
  bus.publish('a', 1);
  await flush();
  assert.equal(bus.getStats().cep!.keyErrors, 2);
});

test('the warning is cumulative while the pattern lives and clears only on clearSequence', async () => {
  const bus = new EventBus();
  bus.defineSequence({
    id: 'recon',
    steps: [{ topic: 'a' }, { topic: 'b' }],
    withinMs: 60_000,
    keyOf: (msg) => {
      const payload = msg.payload as { orderId?: string };
      if (payload.orderId === undefined) throw new Error('missing orderId');
      return payload.orderId;
    },
  });
  bus.publish('a', { note: 'shape changed' });
  await flush();
  assert.equal(bus.getStats().cep!.keyErrors, 1);
  assert.equal(check(bus.exportBusHealth(), 'cep-key-errors').status, 'warn');

  // Payloads heal and the pattern matches again, but the
  // cumulative count does not fall back.
  bus.publish('a', { orderId: 'o1' });
  bus.publish('b', { orderId: 'o1' });
  await flush();
  assert.equal(bus.getStats().cep!.matches, 1);
  assert.equal(bus.getStats().cep!.keyErrors, 1);
  assert.equal(check(bus.exportBusHealth(), 'cep-key-errors').status, 'warn');

  assert.equal(bus.clearSequence('recon'), true);
  assert.equal(bus.getStats().cep!.keyErrors, 0);
  const result = check(bus.exportBusHealth(), 'cep-key-errors');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, PASS_DETAIL);
});

test('the check sits after stream-join-key-errors, before cep-emit-errors, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 82);
  assert.equal(names.indexOf('cep-key-errors'), names.indexOf('stream-join-key-errors') + 1);
  assert.equal(names[names.length - 1], 'stream-join-emit-errors');
});
