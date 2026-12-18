import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, ConfigApplyError } from '../src/bus.ts';
import type { AdmissionRejectionEvent, BusConfigSnapshot } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: per-topic message/payload byte
 * caps (EB-660). `TopicRuleConfig.maxMessageBytes` /
 * `maxPayloadBytes` round-trip the `setTopicMaxMessageBytes` /
 * `setTopicMaxPayloadBytes` admission limits through export / apply /
 * drift, so a restore never silently drops the overload guard. The
 * bus-level default caps are a separate layer and stay out.
 */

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

/** Collects admission-rejection hook events in order. */
function makeSink() {
  const events: AdmissionRejectionEvent[] = [];
  const hook = (event: AdmissionRejectionEvent) => {
    events.push(event);
  };
  return { events, hook };
}

// {"a":"xyz"} is 11 JSON bytes; {"a":"x"} is 9.
const big = { a: 'xyz' };
const small = { a: 'x' };

test('exportBusConfig includes both per-topic byte caps', () => {
  const bus = new EventBus();
  bus.setTopicMaxMessageBytes('orders.**', 1024);
  bus.setTopicMaxPayloadBytes('orders.**', 512);
  bus.setTopicTtl('orders.**', 30_000);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['orders.**'], {
    ttlMs: 30_000,
    maxMessageBytes: 1024,
    maxPayloadBytes: 512,
  });
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).topicRules, snap.topicRules);
});

test('export carries a lone cap without inventing the other', () => {
  const bus = new EventBus();
  bus.setTopicMaxMessageBytes('msg-only', 100);
  bus.setTopicMaxPayloadBytes('payload-only', 200);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['msg-only'], { maxMessageBytes: 100 });
  assert.deepEqual(snap.topicRules['payload-only'], { maxPayloadBytes: 200 });
});

test('applyConfig restores both caps and oversized publishes are rejected live', () => {
  const source = new EventBus();
  source.setTopicMaxMessageBytes('orders', 10);
  source.setTopicMaxPayloadBytes('orders', 10);
  const snap = source.exportBusConfig();

  const { events, hook } = makeSink();
  const bus = new EventBus({ onAdmissionRejected: hook });
  bus.subscribe('orders', () => {});
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, [
    'topicRules["orders"].maxMessageBytes',
    'topicRules["orders"].maxPayloadBytes',
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules['orders'], {
    maxMessageBytes: 10,
    maxPayloadBytes: 10,
  });
  // Both caps trip on the same publish: the message-size reason wins.
  assert.equal(bus.publish('orders', big), 0);
  assert.equal(events.length, 1);
  assert.equal(events[0].reason, 'message-too-big');
  assert.equal(bus.publish('orders', small), 1);
});

test('a restored payload-only cap rejects with payload-too-large', () => {
  const bus = new EventBus();
  bus.subscribe('orders', () => {});
  bus.applyConfig(snapshotWith({ orders: { maxPayloadBytes: 10 } }));
  assert.equal(bus.publish('orders', big), 0);
  assert.equal(bus.publish('orders', small), 1);
  assert.equal(bus.getStats().payloadRejectedBytes, 11);
});

test('applyConfig clears caps absent from the snapshot', () => {
  const bus = new EventBus();
  bus.subscribe('orders', () => {});
  bus.setTopicMaxMessageBytes('orders', 10);
  bus.setTopicMaxPayloadBytes('orders', 10);
  bus.setTopicTtl('orders', 1000);
  assert.equal(bus.publish('orders', big), 0);
  const result = bus.applyConfig(snapshotWith({ orders: { ttlMs: 1000 } }));
  assert.deepEqual(result.applied, [
    'topicRules["orders"].maxMessageBytes',
    'topicRules["orders"].maxPayloadBytes',
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules, { orders: { ttlMs: 1000 } });
  // Cleared for real: the oversized publish is admitted now.
  assert.equal(bus.publish('orders', big), 1);
});

test('dryRun reports both cap changes without mutating', () => {
  const bus = new EventBus();
  bus.setTopicMaxMessageBytes('orders', 100);
  bus.setTopicMaxPayloadBytes('orders', 200);
  const result = bus.applyConfig(
    snapshotWith({ orders: { maxMessageBytes: 300, maxPayloadBytes: 400 } }),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'topicRules["orders"].maxMessageBytes',
      kind: 'topicRule',
      before: 100,
      after: 300,
    },
    {
      path: 'topicRules["orders"].maxPayloadBytes',
      kind: 'topicRule',
      before: 200,
      after: 400,
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().topicRules['orders'], {
    maxMessageBytes: 100,
    maxPayloadBytes: 200,
  });
});

test('detectConfigDrift reports cap changes and clears', () => {
  const bus = new EventBus();
  bus.applyConfig(snapshotWith({ orders: { maxMessageBytes: 100, maxPayloadBytes: 200 } }));
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setTopicMaxMessageBytes('orders', 300);
  bus.clearTopicMaxPayloadBytes('orders');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'topicRules["orders"].maxMessageBytes');
  assert.equal(drift[0].expected, 100);
  assert.equal(drift[0].actual, 300);
  assert.equal(drift[1].path, 'topicRules["orders"].maxPayloadBytes');
  assert.equal(drift[1].expected, 200);
  assert.equal(drift[1].actual, undefined);
});

test('snapshots with illegal byte caps are rejected before mutating', () => {
  const bus = new EventBus();
  bus.setTopicMaxMessageBytes('orders', 100);
  bus.setTopicMaxPayloadBytes('orders', 200);
  const illegalValues: unknown[] = [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, '100', null];
  for (const key of ['maxMessageBytes', 'maxPayloadBytes'] as const) {
    for (const value of illegalValues) {
      assert.throws(
        () =>
          bus.applyConfig(
            snapshotWith({
              orders: { [key]: value } as BusConfigSnapshot['topicRules'][string],
            }),
          ),
        (err) => err instanceof RangeError,
        `${key}=${String(value)}`,
      );
    }
  }
  assert.deepEqual(bus.exportBusConfig().topicRules['orders'], {
    maxMessageBytes: 100,
    maxPayloadBytes: 200,
  });
});

test('an old snapshot without byte-cap keys still applies cleanly', () => {
  const bus = new EventBus();
  const oldSnapshot = snapshotWith({ 'm.**': { ttlMs: 5000, partitions: 2 } });
  const result = bus.applyConfig(oldSnapshot);
  assert.ok(result.applied.includes('topicRules["m.**"].ttlMs'));
  assert.deepEqual(bus.exportBusConfig().topicRules, {
    'm.**': { ttlMs: 5000, partitions: 2 },
  });
  assert.deepEqual(bus.detectConfigDrift(oldSnapshot), []);
});

test('pattern and exact-topic caps coexist and the exact rule wins live', () => {
  const bus = new EventBus();
  bus.setTopicMaxMessageBytes('market.**', 10);
  bus.setTopicMaxPayloadBytes('market.**', 10);
  bus.setTopicMaxMessageBytes('market.btc', 1000);
  bus.setTopicMaxPayloadBytes('market.btc', 1000);
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.topicRules['market.**'], {
    maxMessageBytes: 10,
    maxPayloadBytes: 10,
  });
  assert.deepEqual(snap.topicRules['market.btc'], {
    maxMessageBytes: 1000,
    maxPayloadBytes: 1000,
  });

  const restored = new EventBus();
  restored.subscribe('market.**', () => {});
  restored.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(restored.exportBusConfig().topicRules, snap.topicRules);
  assert.deepEqual(restored.applyConfig(restored.exportBusConfig()).applied, []);
  // Exact-topic caps admit what the pattern caps reject.
  assert.equal(restored.publish('market.btc', big), 1);
  assert.equal(restored.publish('market.eth', big), 0);
});

test('a mid-apply failure rolls the byte caps back', () => {
  const bus = new EventBus();
  bus.setTopicMaxMessageBytes('a.**', 100);
  bus.setTopicMaxPayloadBytes('a.**', 200);
  const before = bus.exportBusConfig();
  // 'a.**' sorts before 'z-broken.**', so both cap changes apply
  // first; the broken TTL then fails at its setter and the rollback
  // must restore the original caps.
  const target: BusConfigSnapshot = {
    ...before,
    topicRules: {
      'a.**': { maxMessageBytes: 300, maxPayloadBytes: 400 },
      'z-broken.**': { ttlMs: -1 },
    },
  };
  assert.throws(
    () => bus.applyConfig(target),
    (err) => {
      assert.ok(err instanceof ConfigApplyError);
      assert.equal(err.failedPath, 'topicRules["z-broken.**"].ttlMs');
      assert.deepEqual(err.applied, [
        'topicRules["a.**"].maxMessageBytes',
        'topicRules["a.**"].maxPayloadBytes',
      ]);
      assert.equal(err.rolledBack, true);
      return true;
    },
  );
  assert.deepEqual(bus.exportBusConfig().topicRules['a.**'], {
    maxMessageBytes: 100,
    maxPayloadBytes: 200,
  });
});

test('bus-level default caps are not snapshotted nor cleared by apply', () => {
  const bus = new EventBus();
  bus.subscribe('orders', () => {});
  bus.setDefaultMaxMessageBytes(10);
  bus.setDefaultMaxPayloadBytes(10);
  // Defaults alone produce no topic rules in the snapshot.
  assert.deepEqual(bus.exportBusConfig().topicRules, {});
  // Applying an empty snapshot leaves the defaults live.
  bus.applyConfig(snapshotWith({}));
  assert.equal(bus.getDefaultMaxMessageBytes(), 10);
  assert.equal(bus.getDefaultMaxPayloadBytes(), 10);
  assert.equal(bus.publish('orders', big), 0);
  assert.equal(bus.publish('orders', small), 1);
});
