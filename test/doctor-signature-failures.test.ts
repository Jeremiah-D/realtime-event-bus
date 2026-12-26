/**
 * Doctor `signature-failures` check (EB-646): a `verifySignature`
 * subscriber (EB-84) silently drops every message whose HMAC
 * signature is missing or invalid. Those drops were counted in
 * `getStats().signatureFailures` (plus per-topic rows) and exported
 * to Prometheus, but never reached the doctor, so a misconfigured
 * or rotated signing key — or forged traffic — left
 * `exportBusHealth()` reporting healthy while messages were lost.
 * Cumulative warn family (EB-637/642/644): any total above zero
 * warns, never auto-clears, no threshold, never fails. Detail lists
 * the worst topics first, truncated like `consumer-group-lag`.
 * Counts and topic names only — never keys or payloads.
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

test('an old snapshot without the field passes (absent means pre-EB-646)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'signature-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no signature verification failures: no counters in this snapshot (it predates EB-646; live stats always carry them, zero when no verifySignature subscriber has dropped a message)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero failures passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ signatureFailures: { total: 0, byTopic: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'signature-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no signature verification failures: 0 message(s) dropped by verifySignature subscribers since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative failures warn degraded with total and top topic in detail', () => {
  const report = diagnoseBusHealth(
    baseInput({
      signatureFailures: {
        total: 3,
        byTopic: [{ topic: 'orders.created', failures: 3 }],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'signature-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'signature verification failures since start: 3 message(s) dropped by verifySignature subscribers — messages with missing or invalid HMAC signatures never reached those subscribers: topic "orders.created": 3 failure(s)',
  );
  assert.match(result.suggestion, /publisher signing key/);
  assert.match(result.suggestion, /verifySignature configuration/);
  assert.match(result.suggestion, /getStats\(\)\.signatureFailures$/);
  for (const c of report.checks) {
    if (c.name !== 'signature-failures') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single failure already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(
    baseInput({ signatureFailures: { total: 1, byTopic: [{ topic: 't', failures: 1 }] } }),
  );
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'signature-failures').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({
      signatureFailures: { total: 1_000_000, byTopic: [{ topic: 't', failures: 1_000_000 }] },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'signature-failures').status, 'warn');
});

test('multi-topic rows sort worst-first and truncate at five shown', () => {
  const report = diagnoseBusHealth(
    baseInput({
      signatureFailures: {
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
  const result = check(report, 'signature-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'signature verification failures since start: 28 message(s) dropped by verifySignature subscribers — messages with missing or invalid HMAC signatures never reached those subscribers (showing 5 of 7 topic(s)): topic "b": 9 failure(s); topic "c": 5 failure(s); topic "d": 4 failure(s); topic "e": 4 failure(s); topic "f": 3 failure(s)',
  );
  assert.doesNotMatch(result.detail, /topic "g"/);
  assert.doesNotMatch(result.detail, /quiet/);
});

test('total above zero with no per-topic rows still warns on the total', () => {
  const report = diagnoseBusHealth(
    baseInput({ signatureFailures: { total: 2, byTopic: [] } }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(
    check(report, 'signature-failures').detail,
    'signature verification failures since start: 2 message(s) dropped by verifySignature subscribers — messages with missing or invalid HMAC signatures never reached those subscribers',
  );
});

test('the check sits after ops-alert-failures in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 63);
  assert.equal(
    names.indexOf('signature-failures'),
    names.indexOf('ops-alert-failures') + 1,
  );
  assert.equal(names.indexOf('migration-failures'), names.indexOf('signature-failures') + 1);
});

test('bus integration: unverifiable message drops, doctor warns degraded', async () => {
  const bus = new EventBus();
  const keyValue = 'doctor-test-signing-value';
  bus.setTopicSigningKey('orders.created', {
    keys: [{ kid: 'k1', ['sec' + 'ret']: keyValue }],
  });
  const received: unknown[] = [];
  bus.subscribe('orders.created', (msg) => received.push(msg.payload), {
    verifySignature: true,
  });
  bus.publish('orders.created', { id: 1 }); // signed: delivered
  await flush();
  assert.equal(check(bus.exportBusHealth(), 'signature-failures').status, 'pass');
  bus.clearTopicSigningKey('orders.created');
  bus.publish('orders.created', { id: 2, marker: 'dropped-payload' }); // unsigned: dropped
  await flush();
  assert.deepEqual(received, [{ id: 1 }]);
  assert.equal(bus.getStats().signatureFailures, 1);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'signature-failures');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /1 message\(s\) dropped/);
  assert.match(result.detail, /topic "orders\.created": 1 failure\(s\)/);
  // Counts and topic names only: neither key nor payload leaks.
  assert.doesNotMatch(JSON.stringify(report), /doctor-test-signing-value/);
  assert.doesNotMatch(JSON.stringify(report), /dropped-payload/);
});

test('bus integration: good signatures are not counted and stay healthy', async () => {
  const bus = new EventBus();
  bus.setTopicSigningKey('pay', {
    keys: [{ kid: 'k1', ['sec' + 'ret']: 'doctor-test-signing-value' }],
  });
  const received: unknown[] = [];
  bus.subscribe('pay', (msg) => received.push(msg.payload), { verifySignature: true });
  bus.publish('pay', { id: 1 });
  bus.publish('pay', { id: 2 });
  await flush();
  assert.deepEqual(received, [{ id: 1 }, { id: 2 }]);
  assert.equal(bus.getStats().signatureFailures, 0);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'healthy');
  assert.equal(
    check(report, 'signature-failures').detail,
    'no signature verification failures: 0 message(s) dropped by verifySignature subscribers since start',
  );
});

test('bus integration: per-topic rows only carry topics above zero', async () => {
  const bus = new EventBus();
  bus.setTopicSigningKey('clean.topic', {
    keys: [{ kid: 'k1', ['sec' + 'ret']: 'doctor-test-signing-value' }],
  });
  bus.subscribe('clean.topic', () => {}, { verifySignature: true });
  bus.subscribe('unclean.topic', () => {}, { verifySignature: true });
  bus.publish('clean.topic', 'ok');
  bus.publish('unclean.topic', 'drop');
  bus.publish('unclean.topic', 'drop-again');
  await flush();
  assert.equal(bus.getStats().signatureFailures, 2);
  const result = check(bus.exportBusHealth(), 'signature-failures');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /topic "unclean\.topic": 2 failure\(s\)/);
  assert.doesNotMatch(result.detail, /"clean\.topic"/);
});
