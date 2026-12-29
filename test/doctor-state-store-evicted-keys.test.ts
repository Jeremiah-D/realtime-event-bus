/**
 * Doctor `state-store-evicted-keys` check (EB-721):
 * the materialized state store (EB-171) bounds its
 * table by `maxKeys` (live-retunable, EB-329) and
 * counts least-recently-updated evictions in
 * `getStats().stateStore.evictedKeys`, yet the doctor
 * never graded it, so key cardinality outgrowing the
 * bound — state silently evicted, downstream reads
 * missing or stale until rebuilt from source — still
 * left `exportBusHealth()` healthy. Cumulative
 * grading: any eviction warns, never fails, and does
 * not self-clear; raising `maxKeys` stops future
 * evictions but does not clear the historical count.
 * `keys == maxKeys` with zero evictions passes — no
 * saturation threshold is invented. Absent passes:
 * store not enabled and old snapshots are
 * indistinguishable. Read-only: eviction policy and
 * `maxKeys` semantics are unchanged.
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

test('an absent summary passes (store not enabled or pre-EB-721 snapshot)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'state-store-evicted-keys');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no state store evicted keys: no state store summary in this snapshot (the state store is not enabled, or the snapshot predates EB-721; the two are indistinguishable here)',
  );
  assert.equal(result.suggestion, 'none');

  // A live bus that never enabled the state store passes via assemble.
  const bus = new EventBus();
  bus.publish('t', 'v1', { key: 'k1' });
  assert.equal(bus.getStats().stateStore, undefined);
  assert.equal(check(bus.exportBusHealth(), 'state-store-evicted-keys').status, 'pass');
});

test('zero evictions pass with exact detail carrying keys and maxKeys', () => {
  const report = diagnoseBusHealth(
    baseInput({ stateStore: { keys: 3, evictedKeys: 0, maxKeys: 10 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'state-store-evicted-keys');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no state store evicted keys: 0 key(s) evicted, 3 key(s) tracked under maxKeys 10 — materialized state has not been lost to the capacity bound',
  );
  assert.equal(result.suggestion, 'none');
});

test('keys exactly at maxKeys with zero evictions still passes (no invented saturation threshold)', () => {
  const report = diagnoseBusHealth(
    baseInput({ stateStore: { keys: 10, evictedKeys: 0, maxKeys: 10 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'state-store-evicted-keys');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no state store evicted keys: 0 key(s) evicted, 10 key(s) tracked under maxKeys 10 — materialized state has not been lost to the capacity bound',
  );
});

test('evictions warn degraded with exact detail and suggestion; huge counts still only warn', () => {
  const report = diagnoseBusHealth(
    baseInput({ stateStore: { keys: 10, evictedKeys: 7, maxKeys: 10 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'state-store-evicted-keys');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '7 state store key(s) evicted: 10 key(s) tracked under maxKeys 10 — key cardinality exceeded the materialized state store bound, so least-recently-updated state was silently evicted and downstream reads may miss or see stale state until rebuilt from source; cumulative grading, not windowed — raising maxKeys stops future evictions but does not clear this historical count',
  );
  assert.equal(
    result.suggestion,
    'investigate key cardinality growth feeding the state store, or raise the bound via setStateStoreMaxKeys if the working set legitimately exceeds maxKeys; confirm via getStats().stateStore that evictedKeys stops climbing (the cumulative count itself does not clear)',
  );
  for (const c of report.checks) {
    if (c.name !== 'state-store-evicted-keys') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(
    baseInput({ stateStore: { keys: 10000, evictedKeys: 5_000_000, maxKeys: 10000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'state-store-evicted-keys').status, 'warn');
});

test('a real bus overflowing a small maxKeys degrades via assemble, without leaking key names', () => {
  const bus = new EventBus();
  bus.enableStateStore({ maxKeys: 2 });
  bus.publish('t', 'v1', { key: 'secret-key-alpha' });
  bus.publish('t', 'v2', { key: 'secret-key-beta' });
  assert.equal(check(bus.exportBusHealth(), 'state-store-evicted-keys').status, 'pass');
  // Third distinct key evicts the least-recently-updated one.
  bus.publish('t', 'v3', { key: 'secret-key-gamma' });

  assert.deepEqual(bus.getStats().stateStore, { keys: 2, evictedKeys: 1, maxKeys: 2 });
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'state-store-evicted-keys');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^1 state store key\(s\) evicted: 2 key\(s\) tracked under maxKeys 2/);
  assert.ok(!result.detail.includes('secret-key'), 'detail must not carry key names');
  assert.ok(!result.suggestion.includes('secret-key'), 'suggestion must not carry key names');
});

test('raising maxKeys via setStateStoreMaxKeys does not clear the cumulative warning', () => {
  const bus = new EventBus();
  bus.enableStateStore({ maxKeys: 2 });
  bus.publish('t', 'v1', { key: 'k1' });
  bus.publish('t', 'v2', { key: 'k2' });
  bus.publish('t', 'v3', { key: 'k3' });
  assert.equal(check(bus.exportBusHealth(), 'state-store-evicted-keys').status, 'warn');

  // Loosening stops future evictions but the historical
  // cumulative count — and therefore the warning — stays.
  bus.setStateStoreMaxKeys(100);
  assert.deepEqual(bus.getStats().stateStore, { keys: 2, evictedKeys: 1, maxKeys: 100 });
  const report = bus.exportBusHealth();
  const result = check(report, 'state-store-evicted-keys');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /2 key\(s\) tracked under maxKeys 100/);
  assert.equal(report.status, 'degraded');
});

test('the check sits after delayed-schedule-skew, before replay-throttled-subscribers, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 76);
  assert.equal(
    names.indexOf('state-store-evicted-keys'),
    names.indexOf('delayed-schedule-skew') + 1,
  );
  assert.equal(names[names.indexOf('state-store-evicted-keys') + 1], 'replay-throttled-subscribers');
  assert.equal(names[names.length - 1], 'replay-throttled-subscribers');
});
