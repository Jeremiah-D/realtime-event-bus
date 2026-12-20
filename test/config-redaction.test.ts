import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, ConfigApplyError, REDACTION_SENTINEL } from '../src/bus.ts';
import type { BusConfigSnapshot, BusMessage } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: sensitive-field redaction
 * rule (EB-670). `TopicRuleConfig.redactionFields` round-trips the
 * `setTopicRedaction` field-path list through export / apply /
 * drift, so a restore never silently drops redaction and lets
 * sensitive values reach the durable log, bridge, fan-out, or a
 * retained snapshot in plaintext again. Only the paths travel in a
 * snapshot — never any masked value.
 */

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

function snapshotWith(topicRules: BusConfigSnapshot['topicRules']): BusConfigSnapshot {
  return {
    v: 1,
    exportedAt: 1,
    acl: [],
    namespaces: {},
    publisherRateLimits: {},
    topicRules,
  };
}

test('exportBusConfig includes redactionFields for exact and pattern rules', () => {
  const bus = new EventBus();
  bus.setTopicRedaction('users', ['user.email', 'payment.card.number']);
  bus.setTopicRedaction('payments.**', ['card.number']);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['users'], {
    redactionFields: ['user.email', 'payment.card.number'],
  });
  assert.deepEqual(snap.topicRules['payments.**'], {
    redactionFields: ['card.number'],
  });
  // Only the patterns as registered appear; no concrete topic rule is
  // invented from match resolution, and JSON round-trips exactly.
  assert.deepEqual(Object.keys(snap.topicRules), ['payments.**', 'users']);
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the rule and publish is really redacted', async () => {
  const source = new EventBus();
  source.setTopicRetained('users', true);
  source.setTopicRedaction('users', ['user.email', 'payment.card.number']);
  const snap = source.exportBusConfig();

  const bus = new EventBus();
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, [
    'topicRules["users"].retained',
    'topicRules["users"].redactionFields',
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);

  const received: BusMessage[] = [];
  bus.subscribe('users', (m) => received.push(m));
  bus.publish(
    'users',
    {
      user: { email: 'alice@example.com', name: 'alice' },
      payment: { card: { number: '4111111111111111' } },
    },
    { retain: true },
  );
  await flush();
  const masked = {
    user: { email: REDACTION_SENTINEL, name: 'alice' },
    payment: { card: { number: REDACTION_SENTINEL } },
  };
  assert.equal(received.length, 1);
  assert.deepEqual(received[0].payload, masked);
  // The retained snapshot a late joiner replays is masked too — the
  // original values were never stored anywhere.
  const late: BusMessage[] = [];
  bus.subscribe('users', (m) => late.push(m));
  assert.equal(late.length, 1);
  assert.deepEqual(late[0].payload, masked);
  assert.ok(!JSON.stringify([received, late]).includes('alice@example.com'));
  assert.ok(!JSON.stringify([received, late]).includes('4111111111111111'));
});

test('applyConfig clears a rule absent from the snapshot', async () => {
  const bus = new EventBus();
  bus.setTopicRedaction('t', ['user.email']);
  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["t"].redactionFields']);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  // Cleared for real: the next publish passes in plaintext.
  const received: unknown[] = [];
  bus.subscribe('t', (m) => received.push(m.payload));
  bus.publish('t', { user: { email: 'alice@example.com' } });
  await flush();
  assert.deepEqual(received, [{ user: { email: 'alice@example.com' } }]);
});

test('an empty field list round-trips as a registered rule', async () => {
  const source = new EventBus();
  source.setTopicRedaction('t', []);
  const snap = source.exportBusConfig();
  // `[]` is written out, distinct from no rule at all.
  assert.deepEqual(snap.topicRules, { t: { redactionFields: [] } });

  const bus = new EventBus();
  bus.setTopicRedaction('t', ['user.email']);
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["t"].redactionFields']);
  assert.deepEqual(bus.exportBusConfig().topicRules, { t: { redactionFields: [] } });
  // The empty rule masks nothing, and re-applying the live export is
  // a no-op (the empty list is not mistaken for absence).
  const received: unknown[] = [];
  bus.subscribe('t', (m) => received.push(m.payload));
  bus.publish('t', { user: { email: 'alice@example.com' } });
  await flush();
  assert.deepEqual(received, [{ user: { email: 'alice@example.com' } }]);
  assert.deepEqual(bus.applyConfig(bus.exportBusConfig()).applied, []);
});

test('dryRun reports the rule change without mutating', () => {
  const bus = new EventBus();
  bus.setTopicRedaction('t', ['user.email']);
  const result = bus.applyConfig(
    snapshotWith({ t: { redactionFields: ['user.email', 'payment.card.number'] } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["t"].redactionFields',
      kind: 'topicRule',
      before: ['user.email'],
      after: ['user.email', 'payment.card.number'],
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { redactionFields: ['user.email'] },
  });
});

test('detectConfigDrift reports rule changes and removals', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith({
      a: { redactionFields: ['user.email'] },
      b: { redactionFields: ['payment.card.number'] },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicRedaction('a', ['user.email', 'user.phone']);
  bus.clearTopicRedaction('b');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].redactionFields');
  assert.deepEqual(drift[0].expected, ['user.email']);
  assert.deepEqual(drift[0].actual, ['user.email', 'user.phone']);
  assert.equal(drift[1].path, 'topicRules["b"].redactionFields');
  assert.deepEqual(drift[1].expected, ['payment.card.number']);
  assert.equal(drift[1].actual, undefined);
});

test('snapshots with illegal redactionFields are rejected without mutating', () => {
  const bus = new EventBus();
  bus.setTopicRedaction('t', ['user.email']);
  const bad = (value: unknown) =>
    snapshotWith({ t: { redactionFields: value as string[] } });
  // Shape violations fail snapshot validation before anything mutates.
  for (const value of ['user.email', [123], [''], [null], 42]) {
    assert.throws(() => bus.applyConfig(bad(value)), TypeError, String(value));
  }
  // Segment-level violations pass the shape check and are rejected by
  // the setter's path parser at apply time, wrapped as a failed apply.
  for (const [value, pattern] of [
    [['a..b'], /empty segment/],
    [['__proto__.x'], /forbidden segment/],
  ] as const) {
    assert.throws(
      () => bus.applyConfig(bad(value)),
      (err) => {
        assert.ok(err instanceof ConfigApplyError);
        assert.equal(err.failedPath, 'topicRules["t"].redactionFields');
        assert.match(err.message, pattern);
        assert.equal(err.rolledBack, true);
        return true;
      },
    );
  }
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: { redactionFields: ['user.email'] },
  });
});

test('an old snapshot without redactionFields still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].retained'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5_000, retained: true },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('a mid-apply failure rolls the rule back to the old field set', async () => {
  const bus = new EventBus();
  bus.setTopicRedaction('a.**', ['user.email']);
  const before = bus.exportBusConfig();
  // 'a.**' sorts before 'z-broken.**', so the redaction change
  // applies first; the broken TTL then fails at its setter and the
  // rollback must restore the original field set.
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { redactionFields: ['payment.card.number'] },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, ['topicRules["a.**"].redactionFields']);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules['a.**'], {
    redactionFields: ['user.email'],
  });
  // Restored for real: email is masked again, the card number (only
  // in the failed target) is not.
  const received: unknown[] = [];
  bus.subscribe('a.x', (m) => received.push(m.payload));
  bus.publish('a.x', {
    user: { email: 'alice@example.com' },
    payment: { card: { number: '4111111111111111' } },
  });
  await flush();
  assert.deepEqual(received, [
    {
      user: { email: REDACTION_SENTINEL },
      payment: { card: { number: '4111111111111111' } },
    },
  ]);
});
