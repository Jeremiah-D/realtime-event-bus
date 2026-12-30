import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, CircuitBreakerOpenError } from '../src/bus.ts';
import type { BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-topic publish circuit
 * breaker rule (EB-725). `TopicRuleConfig.publishCircuitBreaker`
 * round-trips the explicitly armed `setPublishCircuitBreaker`
 * thresholds (defaults materialized) through export / apply / drift,
 * so a restore never silently drops the fast-fail protection. Only
 * the thresholds travel — never the live gate state or counters —
 * and a record materialized from the bus-level default
 * (`setDefaultPublishCircuitBreaker`, EB-533) is not an explicit
 * rule and never exports as one.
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

/**
 * Subscribes a throwing handler with a health probe and drives it to
 * the degraded (auto-paused) state, so publishes find every
 * subscriber degraded.
 */
async function degradeSubscriber(bus: EventBus, topic: string): Promise<string> {
  const sub = bus.subscribe(
    topic,
    () => {
      throw new Error('boom');
    },
    { healthProbe: { maxConsecutiveFailures: 3 } },
  );
  bus.publish(topic, 'a');
  bus.publish(topic, 'b');
  bus.publish(topic, 'c');
  await flush();
  assert.equal(bus.subscriberHealth(sub.id).degraded, true);
  return sub.id;
}

test('exportBusConfig includes publishCircuitBreaker with defaults materialized', () => {
  const bus = new EventBus();
  bus.setPublishCircuitBreaker('orders.eu', { consecutiveShedPublishes: 2 });
  bus.setPublishCircuitBreaker('orders.us', { halfOpenProbeIntervalMs: 250 });
  bus.setPublishCircuitBreaker('bulk');
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules, {
    bulk: {
      publishCircuitBreaker: { consecutiveShedPublishes: 5, halfOpenProbeIntervalMs: 1000 },
    },
    'orders.eu': {
      publishCircuitBreaker: { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: 1000 },
    },
    'orders.us': {
      publishCircuitBreaker: { consecutiveShedPublishes: 5, halfOpenProbeIntervalMs: 250 },
    },
  });
  // JSON round-trips exactly; no gate state or counters travel.
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('applyConfig restores the rule onto a new bus and it really trips', async () => {
  const source = new EventBus();
  source.setPublishCircuitBreaker('t', {
    consecutiveShedPublishes: 2,
    halfOpenProbeIntervalMs: 500,
  });
  const snap = source.exportBusConfig();

  const bus = new EventBus();
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, ['topicRules["t"].publishCircuitBreaker']);
  assert.deepEqual(bus.exportBusConfig().topicRules, snap.topicRules);
  assert.deepEqual(bus.publishCircuitBreaker('t'), {
    topic: 't',
    consecutiveShedPublishes: 2,
    halfOpenProbeIntervalMs: 500,
    state: 'closed',
    consecutiveBlocked: 0,
    rejectedMessages: 0,
  });

  // The restored breaker is armed, not just recorded: two
  // all-degraded publishes trip it and the third fast-fails.
  await degradeSubscriber(bus, 't');
  bus.publish('t', 'd');
  assert.equal(bus.circuitBreakerState('t'), 'closed');
  bus.publish('t', 'e');
  assert.equal(bus.circuitBreakerState('t'), 'open');
  assert.throws(() => bus.publish('t', 'f'), CircuitBreakerOpenError);
});

test('detectConfigDrift reports threshold changes and removals', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith({
      a: {
        publishCircuitBreaker: { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: 500 },
      },
      b: {
        publishCircuitBreaker: { consecutiveShedPublishes: 3, halfOpenProbeIntervalMs: 1000 },
      },
    }),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.revisePublishCircuitBreaker('a', { consecutiveShedPublishes: 4 });
  bus.clearPublishCircuitBreaker('b');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["a"].publishCircuitBreaker');
  assert.deepEqual(drift[0].expected, {
    consecutiveShedPublishes: 2,
    halfOpenProbeIntervalMs: 500,
  });
  assert.deepEqual(drift[0].actual, {
    consecutiveShedPublishes: 4,
    halfOpenProbeIntervalMs: 500,
  });
  assert.equal(drift[1].path, 'topicRules["b"].publishCircuitBreaker');
  assert.deepEqual(drift[1].expected, {
    consecutiveShedPublishes: 3,
    halfOpenProbeIntervalMs: 1000,
  });
  assert.equal(drift[1].actual, undefined);
});

test('applying new thresholds to an open breaker preserves state and counters', async () => {
  const bus = new EventBus();
  await degradeSubscriber(bus, 't');
  bus.setPublishCircuitBreaker('t', {
    consecutiveShedPublishes: 1,
    halfOpenProbeIntervalMs: 60_000,
  });
  bus.publish('t', 'd'); // trips open immediately
  assert.equal(bus.circuitBreakerState('t'), 'open');
  assert.throws(() => bus.publish('t', 'nope'), CircuitBreakerOpenError);
  assert.throws(() => bus.publish('t', 'nope'), CircuitBreakerOpenError);
  const before = bus.publishCircuitBreaker('t');
  assert.equal(before?.rejectedMessages, 2);

  const result = bus.applyConfig(
    snapshotWith({
      t: {
        publishCircuitBreaker: { consecutiveShedPublishes: 9, halfOpenProbeIntervalMs: 250 },
      },
    }),
  );
  assert.deepEqual(result.applied, ['topicRules["t"].publishCircuitBreaker']);
  // Thresholds moved; the gate did not re-close and no counter reset.
  assert.deepEqual(bus.publishCircuitBreaker('t'), {
    topic: 't',
    consecutiveShedPublishes: 9,
    halfOpenProbeIntervalMs: 250,
    state: 'open',
    consecutiveBlocked: before?.consecutiveBlocked,
    rejectedMessages: 2,
  });
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: {
      publishCircuitBreaker: { consecutiveShedPublishes: 9, halfOpenProbeIntervalMs: 250 },
    },
  });
});

test('applyConfig removing the rule disarms the breaker', async () => {
  const bus = new EventBus();
  await degradeSubscriber(bus, 't');
  bus.setPublishCircuitBreaker('t', { consecutiveShedPublishes: 1 });

  const result = bus.applyConfig(snapshotWith({}));
  assert.deepEqual(result.applied, ['topicRules["t"].publishCircuitBreaker']);
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  assert.equal(bus.circuitBreakerState('t'), undefined);
  // Disarmed for real: all-degraded publishes no longer trip anything.
  bus.publish('t', 'd');
  bus.publish('t', 'e');
  assert.equal(bus.circuitBreakerState('t'), undefined);
});

test('a fromDefault record and the bus default never export as explicit rules', async () => {
  const bus = new EventBus();
  bus.setDefaultPublishCircuitBreaker({ consecutiveShedPublishes: 2 });
  await degradeSubscriber(bus, 't');
  bus.publish('t', 'd'); // materializes a fromDefault record
  assert.equal(bus.circuitBreakerState('t'), 'closed');
  // Neither the materialized record nor the default itself travels,
  // and no empty topicRules entry is conjured for the topic.
  assert.deepEqual(bus.exportBusConfig().topicRules, {});

  // An explicit rule for the same topic coexists with the default:
  // only the explicit thresholds export.
  bus.setPublishCircuitBreaker('u', { consecutiveShedPublishes: 7 });
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    u: {
      publishCircuitBreaker: { consecutiveShedPublishes: 7, halfOpenProbeIntervalMs: 1000 },
    },
  });
});

test('applying an explicit rule onto a fromDefault record makes it explicit', async () => {
  const bus = new EventBus();
  bus.setDefaultPublishCircuitBreaker({
    consecutiveShedPublishes: 2,
    halfOpenProbeIntervalMs: 500,
  });
  await degradeSubscriber(bus, 't');
  bus.publish('t', 'd'); // materializes fromDefault, streak 1
  bus.publish('t', 'e'); // trips open under the default thresholds
  assert.equal(bus.circuitBreakerState('t'), 'open');
  assert.throws(() => bus.publish('t', 'nope'), CircuitBreakerOpenError);

  bus.applyConfig(
    snapshotWith({
      t: {
        publishCircuitBreaker: { consecutiveShedPublishes: 4, halfOpenProbeIntervalMs: 250 },
      },
    }),
  );
  // The gate state and counters survive, the thresholds are the
  // snapshot's, and the rule now exports as explicit.
  assert.deepEqual(bus.publishCircuitBreaker('t'), {
    topic: 't',
    consecutiveShedPublishes: 4,
    halfOpenProbeIntervalMs: 250,
    state: 'open',
    consecutiveBlocked: 2,
    rejectedMessages: 1,
  });
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: {
      publishCircuitBreaker: { consecutiveShedPublishes: 4, halfOpenProbeIntervalMs: 250 },
    },
  });
  // A later default revision must not retune the now-explicit record.
  bus.setDefaultPublishCircuitBreaker({ consecutiveShedPublishes: 9 });
  assert.equal(bus.publishCircuitBreaker('t')?.consecutiveShedPublishes, 4);
});

test('dryRun reports the rule change without mutating', () => {
  const bus = new EventBus();
  bus.setPublishCircuitBreaker('t', { consecutiveShedPublishes: 2 });
  const result = bus.applyConfig(
    snapshotWith({
      t: {
        publishCircuitBreaker: { consecutiveShedPublishes: 3, halfOpenProbeIntervalMs: 250 },
      },
    }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["t"].publishCircuitBreaker',
      kind: 'topicRule',
      before: { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: 1000 },
      after: { consecutiveShedPublishes: 3, halfOpenProbeIntervalMs: 250 },
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: {
      publishCircuitBreaker: { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: 1000 },
    },
  });
});

test('snapshots with illegal publishCircuitBreaker values are rejected without mutating', () => {
  const bus = new EventBus();
  bus.setPublishCircuitBreaker('t', { consecutiveShedPublishes: 2 });
  const illegal: unknown[] = [
    null,
    'armed',
    true,
    [],
    {},
    { consecutiveShedPublishes: 2 },
    { halfOpenProbeIntervalMs: 500 },
    { consecutiveShedPublishes: 0, halfOpenProbeIntervalMs: 500 },
    { consecutiveShedPublishes: 1.5, halfOpenProbeIntervalMs: 500 },
    { consecutiveShedPublishes: -2, halfOpenProbeIntervalMs: 500 },
    { consecutiveShedPublishes: '2', halfOpenProbeIntervalMs: 500 },
    { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: 0 },
    { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: -1 },
    { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: NaN },
    { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: Infinity },
    { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: '500' },
  ];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig(
          snapshotWith({
            t: { publishCircuitBreaker: value as never },
          }),
        ),
      (err) => err instanceof TypeError || err instanceof RangeError,
      JSON.stringify(value),
    );
  }
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    t: {
      publishCircuitBreaker: { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: 1000 },
    },
  });
  assert.equal(bus.circuitBreakerState('t'), 'closed');
});

test('an old snapshot without publishCircuitBreaker still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { retained: true, ttlMs: 5_000 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].retained'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { retained: true, ttlMs: 5_000 },
  });
});

test('the rule coexists with other topic rules on the same pattern', () => {
  const bus = new EventBus();
  bus.setTopicTtl('t', 5_000);
  bus.setPublishCircuitBreaker('t', { consecutiveShedPublishes: 2 });
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules, {
    t: {
      ttlMs: 5_000,
      publishCircuitBreaker: { consecutiveShedPublishes: 2, halfOpenProbeIntervalMs: 1000 },
    },
  });

  const restored = new EventBus();
  restored.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(restored.exportBusConfig().topicRules, snap.topicRules);
});
