/**
 * Doctor `migration-failures` check (EB-649): a `schemaVersion`
 * subscriber (EB-186) silently drops every message whose write
 * version cannot reach its declared version — a missing migration
 * hop or a throwing transform. Those drops were counted in
 * `getStats().migrationFailures` (plus per-topic rows) and exported
 * to Prometheus, but never reached the doctor, so a publisher
 * schema bump with a gap in the migration chain left
 * `exportBusHealth()` reporting healthy while older subscribers
 * lost messages. Cumulative warn family (EB-646): any total above
 * zero warns, never auto-clears, no threshold, never fails. Detail
 * lists the worst topics first, truncated like
 * `signature-failures`. Counts and topic names only — never
 * payloads.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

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

test('an old snapshot without the field passes (absent means pre-EB-649)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'migration-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no schema migration failures: no counters in this snapshot (it predates EB-649; live stats always carry them, zero when no schemaVersion subscriber has dropped a message)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero failures passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ migrationFailures: { total: 0, byTopic: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'migration-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no schema migration failures: 0 message(s) dropped for schemaVersion subscribers since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative failures warn degraded with total and top topic in detail', () => {
  const report = diagnoseBusHealth(
    baseInput({
      migrationFailures: {
        total: 3,
        byTopic: [{ topic: 'orders.created', failures: 3 }],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'migration-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'schema migration failures since start: 3 message(s) dropped for schemaVersion subscribers — no migration path reached the declared schema version (missing hop or throwing transform), so those messages never entered the subscribers\' queues: topic "orders.created": 3 failure(s)',
  );
  assert.match(result.suggestion, /schema migration chain/);
  assert.match(result.suggestion, /setSchemaMigration/);
  assert.match(result.suggestion, /getStats\(\)\.migrationFailures$/);
  for (const c of report.checks) {
    if (c.name !== 'migration-failures') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single failure already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(
    baseInput({ migrationFailures: { total: 1, byTopic: [{ topic: 't', failures: 1 }] } }),
  );
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'migration-failures').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({
      migrationFailures: { total: 1_000_000, byTopic: [{ topic: 't', failures: 1_000_000 }] },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'migration-failures').status, 'warn');
});

test('multi-topic rows sort worst-first and truncate at five shown', () => {
  const report = diagnoseBusHealth(
    baseInput({
      migrationFailures: {
        total: 28,
        byTopic: [
          { topic: 'a', failures: 1 },
          { topic: 'g', failures: 2 },
          { topic: 'b', failures: 9 },
          { topic: 'f', failures: 3 },
          { topic: 'c', failures: 5 },
          { topic: 'e', failures: 4 },
          { topic: 'd', failures: 4 },
          { topic: 'quiet', failures: 0 },
        ],
      },
    }),
  );
  const result = check(report, 'migration-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'schema migration failures since start: 28 message(s) dropped for schemaVersion subscribers — no migration path reached the declared schema version (missing hop or throwing transform), so those messages never entered the subscribers\' queues (showing 5 of 7 topic(s)): topic "b": 9 failure(s); topic "c": 5 failure(s); topic "d": 4 failure(s); topic "e": 4 failure(s); topic "f": 3 failure(s)',
  );
  assert.doesNotMatch(result.detail, /topic "g"/);
  assert.doesNotMatch(result.detail, /quiet/);
});

test('total above zero with no per-topic rows still warns on the total', () => {
  const report = diagnoseBusHealth(
    baseInput({ migrationFailures: { total: 2, byTopic: [] } }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(
    check(report, 'migration-failures').detail,
    'schema migration failures since start: 2 message(s) dropped for schemaVersion subscribers — no migration path reached the declared schema version (missing hop or throwing transform), so those messages never entered the subscribers\' queues',
  );
});

test('the check sits after signature-failures in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 28);
  assert.equal(
    names.indexOf('migration-failures'),
    names.indexOf('signature-failures') + 1,
  );
  assert.equal(names.indexOf('decrypt-failures'), names.indexOf('migration-failures') + 1);
});

test('bus integration: missing hop drops, doctor warns degraded, no payload leak', async () => {
  const bus = new EventBus();
  bus.setSchemaMigration('orders', 1, 2, (p) => p);
  const received: unknown[] = [];
  bus.subscribe('orders', (msg) => received.push(msg.payload), { schemaVersion: 3 });
  bus.publish('orders', { v: 2, marker: 'dropped-payload' }, { schemaVersion: 2 });
  await flush();
  // No hop 2->3: fail-closed drop, counted.
  assert.deepEqual(received, []);
  assert.equal(bus.getStats().migrationFailures, 1);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'migration-failures');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /1 message\(s\) dropped/);
  assert.match(result.detail, /topic "orders": 1 failure\(s\)/);
  assert.doesNotMatch(JSON.stringify(report), /dropped-payload/);
});

test('bus integration: successful migration is not counted and stays healthy', async () => {
  const bus = new EventBus();
  bus.setSchemaMigration('orders', 1, 2, (p) => ({
    ...(p as Record<string, unknown>),
    v: 2,
  }));
  const received: unknown[] = [];
  bus.subscribe('orders', (msg) => received.push(msg.payload), { schemaVersion: 2 });
  bus.publish('orders', { v: 1 }, { schemaVersion: 1 });
  await flush();
  assert.deepEqual(received, [{ v: 2 }]);
  assert.equal(bus.getStats().migrationFailures, 0);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'healthy');
  assert.equal(
    check(report, 'migration-failures').detail,
    'no schema migration failures: 0 message(s) dropped for schemaVersion subscribers since start',
  );
});

test('bus integration: per-topic rows only carry topics above zero', async () => {
  const bus = new EventBus();
  bus.setSchemaMigration('clean.topic', 1, 2, (p) => p);
  bus.subscribe('clean.topic', () => {}, { schemaVersion: 2 });
  bus.subscribe('broken.topic', () => {}, { schemaVersion: 2 });
  bus.publish('clean.topic', { v: 1 }, { schemaVersion: 1 });
  bus.publish('broken.topic', { v: 1 }, { schemaVersion: 1 });
  bus.publish('broken.topic', { v: 1 }, { schemaVersion: 1 });
  await flush();
  assert.equal(bus.getStats().migrationFailures, 2);
  const result = check(bus.exportBusHealth(), 'migration-failures');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /topic "broken\.topic": 2 failure\(s\)/);
  assert.doesNotMatch(result.detail, /"clean\.topic"/);
});
