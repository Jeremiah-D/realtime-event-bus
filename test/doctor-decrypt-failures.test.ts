/**
 * Doctor `decrypt-failures` check (EB-651): a sealed message
 * (EB-179 topic encryption) whose envelope cannot be opened at
 * delivery — unknown key id, elapsed rotation grace, a cleared
 * encryption rule, or a tampered envelope — is dropped fail-closed
 * and never enters the subscriber's queue. Those drops were counted
 * in `getStats().decryptFailures` (plus per-topic rows) and exported
 * to Prometheus, but never reached the doctor, so a pruned key or an
 * expired grace window left `exportBusHealth()` reporting healthy
 * while subscribers silently lost messages. Cumulative warn family
 * (EB-646/649): any total above zero warns, never auto-clears, no
 * threshold, never fails. Detail lists the worst topics first,
 * truncated like `signature-failures`. Counts and topic names only —
 * never key ids or payloads.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';
import { randomAes256Key } from '../src/encrypt.ts';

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

test('an old snapshot without the field passes (absent means pre-EB-651)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'decrypt-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no decryption failures: no counters in this snapshot (it predates EB-651; live stats always carry them, zero when no sealed message has been dropped)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero failures passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ decryptFailures: { total: 0, byTopic: [] } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'decrypt-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no decryption failures: 0 sealed message(s) dropped fail-closed at delivery since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative failures warn degraded with total and top topic in detail', () => {
  const report = diagnoseBusHealth(
    baseInput({
      decryptFailures: {
        total: 3,
        byTopic: [{ topic: 'pay.events', failures: 3 }],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'decrypt-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'decryption failures since start: 3 sealed message(s) dropped fail-closed at delivery — the envelope could not be opened (unknown key id, elapsed rotation grace, cleared encryption rule, or tampered envelope), so those messages never entered the subscribers\' queues: topic "pay.events": 3 failure(s)',
  );
  assert.match(result.suggestion, /topic encryption keys/);
  assert.match(result.suggestion, /setTopicEncryptionKey/);
  assert.match(result.suggestion, /getStats\(\)\.decryptFailures$/);
  for (const c of report.checks) {
    if (c.name !== 'decrypt-failures') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single failure already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(
    baseInput({ decryptFailures: { total: 1, byTopic: [{ topic: 't', failures: 1 }] } }),
  );
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'decrypt-failures').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({
      decryptFailures: { total: 1_000_000, byTopic: [{ topic: 't', failures: 1_000_000 }] },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'decrypt-failures').status, 'warn');
});

test('multi-topic rows sort worst-first and truncate at five shown', () => {
  const report = diagnoseBusHealth(
    baseInput({
      decryptFailures: {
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
  const result = check(report, 'decrypt-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'decryption failures since start: 28 sealed message(s) dropped fail-closed at delivery — the envelope could not be opened (unknown key id, elapsed rotation grace, cleared encryption rule, or tampered envelope), so those messages never entered the subscribers\' queues (showing 5 of 7 topic(s)): topic "b": 9 failure(s); topic "c": 5 failure(s); topic "d": 4 failure(s); topic "e": 4 failure(s); topic "f": 3 failure(s)',
  );
  assert.doesNotMatch(result.detail, /topic "g"/);
  assert.doesNotMatch(result.detail, /quiet/);
});

test('total above zero with no per-topic rows still warns on the total', () => {
  const report = diagnoseBusHealth(baseInput({ decryptFailures: { total: 2, byTopic: [] } }));
  assert.equal(report.status, 'degraded');
  assert.equal(
    check(report, 'decrypt-failures').detail,
    'decryption failures since start: 2 sealed message(s) dropped fail-closed at delivery — the envelope could not be opened (unknown key id, elapsed rotation grace, cleared encryption rule, or tampered envelope), so those messages never entered the subscribers\' queues',
  );
});

test('the check sits after migration-failures in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 36);
  assert.equal(names.indexOf('decrypt-failures'), names.indexOf('migration-failures') + 1);
  assert.equal(names.indexOf('rebalance-listener-errors'), names.indexOf('decrypt-failures') + 1);
});

test('bus integration: cleared key drops fail-closed, doctor warns, no key id or payload leak', async () => {
  const bus = new EventBus();
  try {
    bus.setTopicEncryptionKey('pay.*', {
      keys: [{ keyId: 'k-secret-id', key: randomAes256Key() }],
    });
    const received: unknown[] = [];
    bus.subscribe('pay.events', (msg) => received.push(msg.payload));
    bus.publish('pay.events', { marker: 'dropped-payload' });
    // The sealed message is queued; the rule vanishes before the drain.
    bus.clearTopicEncryption('pay.*');
    await flush();
    await flush();
    assert.deepEqual(received, []);
    assert.equal(bus.getStats().decryptFailures, 1);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'decrypt-failures');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /1 sealed message\(s\) dropped/);
    assert.match(result.detail, /topic "pay\.events": 1 failure\(s\)/);
    assert.doesNotMatch(JSON.stringify(report), /dropped-payload/);
    assert.doesNotMatch(JSON.stringify(report), /k-secret-id/);
  } finally {
    await bus.close();
  }
});

test('bus integration: successful decryption is not counted and stays healthy', async () => {
  const bus = new EventBus();
  try {
    bus.setTopicEncryptionKey('pay.*', { keys: [{ keyId: 'k1', key: randomAes256Key() }] });
    const received: unknown[] = [];
    bus.subscribe('pay.events', (msg) => received.push(msg.payload));
    bus.publish('pay.events', { v: 1 });
    await flush();
    await flush();
    assert.deepEqual(received, [{ v: 1 }]);
    assert.equal(bus.getStats().decryptFailures, 0);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'healthy');
    assert.equal(
      check(report, 'decrypt-failures').detail,
      'no decryption failures: 0 sealed message(s) dropped fail-closed at delivery since start',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: per-topic rows only carry topics above zero', async () => {
  const bus = new EventBus();
  try {
    bus.setTopicEncryptionKey('clean.*', { keys: [{ keyId: 'k1', key: randomAes256Key() }] });
    bus.setTopicEncryptionKey('broken.*', { keys: [{ keyId: 'k1', key: randomAes256Key() }] });
    bus.subscribe('clean.topic', () => {});
    bus.subscribe('broken.topic', () => {});
    bus.publish('clean.topic', { v: 1 });
    bus.publish('broken.topic', { v: 1 });
    bus.publish('broken.topic', { v: 1 });
    bus.clearTopicEncryption('broken.*');
    await flush();
    await flush();
    assert.equal(bus.getStats().decryptFailures, 2);
    const result = check(bus.exportBusHealth(), 'decrypt-failures');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /topic "broken\.topic": 2 failure\(s\)/);
    assert.doesNotMatch(result.detail, /"clean\.topic"/);
  } finally {
    await bus.close();
  }
});
