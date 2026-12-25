/**
 * Doctor `unregistered-topic-publishes` check (EB-692):
 * publishes to a topic with no live catalog registration
 * (EB-77) are counted in the cumulative
 * `getStats().unregisteredTopicPublishes`. The catalog is
 * advisory — the publish is never blocked and delivers
 * normally to any matching subscriber — so no check graded it:
 * a producer publishing to a typo'd topic name, or one that
 * forgot `registerTopic`, kept flowing while its intended
 * consumers saw nothing and `exportBusHealth()` reported
 * healthy. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691):
 * any total above zero warns, never auto-clears, no
 * threshold, never fails. A bus that never registered any
 * topic is not using the advisory catalog, so its
 * unregistered publishes pass as normal operation with the
 * count as evidence (the EB-648 explicit-denial twist); only
 * a catalog in use makes a miss warn. Read-only: catalog
 * semantics and the `onUnregisteredTopic` hook are unchanged,
 * and topic
 * names and payloads never enter the report.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

/** Yields until the bus's scheduled microtask flush has run. */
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

test('an old snapshot without the field passes (absent means pre-EB-692)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'unregistered-topic-publishes');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no unregistered-topic publishes: no counters in this snapshot (it predates EB-692; live stats always carry them, zero when every published topic had a live catalog registration)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero unregistered-topic publishes passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ unregisteredTopicPublishes: { total: 0, catalogTopics: 1 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'unregistered-topic-publishes');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no unregistered-topic publishes: 0 publish(es) to a topic with no live catalog registration since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative unregistered-topic publishes warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ unregisteredTopicPublishes: { total: 3, catalogTopics: 2 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'unregistered-topic-publishes');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    "unregistered-topic publishes since start: 3 publish(es) to a topic with no live catalog registration (catalog holds 2 registered topic(s)) — the catalog is advisory so those publishes were admitted and delivered normally to any matching subscriber, but a typo'd topic name or a producer that forgot to register means the intended consumers may never see them, and the counter does not auto-clear when the topic is registered later",
  );
  assert.equal(
    result.suggestion,
    'check producer topic names against the catalog and register intended topics via registerTopic (or fix the typo at the producer); the counter is cumulative and does not auto-clear — and compare getStats().unregisteredTopicPublishes',
  );
  for (const c of report.checks) {
    if (c.name !== 'unregistered-topic-publishes') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single unregistered-topic publish already warns', () => {
  const report = diagnoseBusHealth(
    baseInput({ unregisteredTopicPublishes: { total: 1, catalogTopics: 1 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'unregistered-topic-publishes');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^unregistered-topic publishes since start: 1 publish\(es\) /);
});

test('catalog not in use passes with the count as evidence, however large', () => {
  const report = diagnoseBusHealth(
    baseInput({ unregisteredTopicPublishes: { total: 500, catalogTopics: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'unregistered-topic-publishes');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no unregistered-topic publishes graded: 500 publish(es) to a topic with no live catalog registration since start, but no topic was ever registered — the advisory catalog is not in use on this bus, so unregistered publishes are normal operation, not a typo signal',
  );
  assert.equal(result.suggestion, 'none');
});

test('huge counts still only warn (no threshold, never fail)', () => {
  const huge = diagnoseBusHealth(
    baseInput({ unregisteredTopicPublishes: { total: 1_000_000, catalogTopics: 1 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'unregistered-topic-publishes').status, 'warn');
});

test('coexists with subscription-expiry without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      unregisteredTopicPublishes: { total: 2, catalogTopics: 1 },
      subscriptionExpiry: { leaseTotal: 1, idleTotal: 0 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'unregistered-topic-publishes').status, 'warn');
  assert.equal(check(report, 'subscription-expiry').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      unregisteredTopicPublishes: { total: 0, catalogTopics: 1 },
      subscriptionExpiry: { leaseTotal: 0, idleTotal: 0 },
    }),
  );
  assert.equal(check(clean, 'unregistered-topic-publishes').status, 'pass');
  assert.equal(check(clean, 'subscription-expiry').status, 'pass');
});

test('the check sits after subscription-expiry in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 55);
  assert.equal(
    names.indexOf('unregistered-topic-publishes'),
    names.indexOf('subscription-expiry') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('unregistered-topic-publishes') + 10,
  );
});

test('bus integration: real unregistered publishes warn, match getStats, counts only, and do not auto-clear', async () => {
  const bus = new EventBus();
  try {
    bus.registerTopic({ topic: 'hunter2-known-topic' });
    const received: unknown[] = [];
    bus.subscribe('**', (msg) => received.push(msg.payload));
    const before = check(bus.exportBusHealth(), 'unregistered-topic-publishes');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 publish\(es\)/);

    // The catalog is advisory: the unregistered publishes are
    // admitted and delivered to the wildcard subscriber.
    assert.equal(bus.publish('hunter2-known-topic', 'hunter2-payload-a'), 1);
    assert.equal(bus.publish('hunter2-mystery-topic', 'hunter2-payload-b'), 1);
    assert.equal(bus.publish('hunter2-mystery-topic', 'hunter2-payload-c'), 1);
    await flush();
    assert.deepEqual(received, [
      'hunter2-payload-a',
      'hunter2-payload-b',
      'hunter2-payload-c',
    ]);
    assert.equal(bus.getStats().unregisteredTopicPublishes, 2);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'unregistered-topic-publishes');
    assert.equal(result.status, 'warn');
    assert.match(
      result.detail,
      /^unregistered-topic publishes since start: 2 publish\(es\) /,
    );
    for (const leaked of [
      'hunter2-known-topic',
      'hunter2-mystery-topic',
      'hunter2-payload-b',
    ]) {
      assert.ok(!result.detail.includes(leaked), leaked);
      assert.ok(!result.suggestion.includes(leaked), leaked);
    }
    assert.match(result.suggestion, /registerTopic/);
    assert.match(
      result.suggestion,
      /getStats\(\)\.unregisteredTopicPublishes$/,
    );

    // Registering the topic later stops the counter growing
    // but does not clear it: the warning stays.
    bus.registerTopic({ topic: 'hunter2-mystery-topic' });
    assert.equal(bus.publish('hunter2-mystery-topic', 'd'), 1);
    await flush();
    assert.equal(bus.getStats().unregisteredTopicPublishes, 2);
    const after = check(bus.exportBusHealth(), 'unregistered-topic-publishes');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 2 publish\(es\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: only registered topics published passes as zero', async () => {
  const bus = new EventBus();
  try {
    bus.registerTopic({ topic: 't' });
    const received: number[] = [];
    bus.subscribe('t', (msg) => received.push(msg.payload));
    for (let i = 0; i < 10; i++) assert.equal(bus.publish('t', i), 1);
    await flush();
    assert.deepEqual(received, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    assert.equal(bus.getStats().unregisteredTopicPublishes, 0);
    const result = check(bus.exportBusHealth(), 'unregistered-topic-publishes');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no unregistered-topic publishes: 0 publish(es) to a topic with no live catalog registration since start',
    );
  } finally {
    await bus.close();
  }
});

test('bus integration: a catalog-less bus passes however much it publishes', async () => {
  const bus = new EventBus();
  try {
    const received: number[] = [];
    bus.subscribe('t', (msg) => received.push(msg.payload));
    for (let i = 0; i < 10; i++) assert.equal(bus.publish('t', i), 1);
    await flush();
    assert.deepEqual(received, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    assert.equal(bus.getStats().unregisteredTopicPublishes, 10);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'healthy');
    const result = check(report, 'unregistered-topic-publishes');
    assert.equal(result.status, 'pass');
    assert.match(result.detail, /^no unregistered-topic publishes graded: 10 publish\(es\) /);
  } finally {
    await bus.close();
  }
});
