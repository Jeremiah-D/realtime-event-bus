/**
 * Doctor `topic-rate-limited` check (EB-702): the per-topic
 * publish rate limit (`setTopicRateLimit`) sheds publishes
 * when the topic's token bucket is exhausted, counted in the
 * cumulative `getStats().rateLimitedMessages` / per-topic
 * `TopicStats.rateLimitedMessages`, but no check graded it:
 * the bus-wide lane (EB-689) and the per-publisher/per-key
 * lanes (EB-690) were graded, while a topic limit set below
 * offered load kept shedding publishes that never deliver
 * with `exportBusHealth()` reporting healthy. Unlike the
 * EB-689/690 admission sheds, each per-topic shed consumes a
 * sequence number, so subscribers observe a gap. Cumulative
 * warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700/701):
 * a total above zero warns, never auto-clears, no threshold,
 * never fails. Topic names and counts only: publisher
 * identities and payloads never enter the report. Read-only:
 * the limiter, sequence-number consumption, and admission
 * semantics are unchanged.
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

test('an old snapshot without the field passes (absent means pre-EB-702)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'topic-rate-limited');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no topic rate-limited publishes: no counters in this snapshot (it predates EB-702; live stats always carry them, zero when no per-topic publish rate limit ever shed)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero total passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ topicRateLimited: { total: 0, byTopic: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'topic-rate-limited');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no topic rate-limited publishes: 0 publish(es) shed by a per-topic publish rate limit since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative shed warns degraded with exact detail and suggestion, worst topics first', () => {
  const report = diagnoseBusHealth(
    baseInput({
      topicRateLimited: {
        total: 5,
        byTopic: [
          { topic: 'payments', rateLimited: 2 },
          { topic: 'orders', rateLimited: 3 },
          { topic: 'quiet', rateLimited: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'topic-rate-limited');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'topic rate-limited publishes since start: 5 publish(es) shed because a per-topic publish rate limit token bucket was exhausted — those publishes were never fanned out and will not deliver, each shed consumed a sequence number so subscribers observe a gap, and the counter does not auto-clear when the bucket refills: topic "orders": 3 rate-limited; topic "payments": 2 rate-limited',
  );
  assert.equal(
    result.suggestion,
    'check whether the per-topic publish rate limits on the listed topics still match offered load and raise them via setTopicRateLimit if the shed is unintended (or shed load upstream) — this is the per-topic lane, distinct from the bus-wide global-rate-limited and per-publisher/per-key publish-rate-limited lanes; the counter is cumulative and does not auto-clear — and compare getStats().rateLimitedMessages and the per-topic rateLimitedMessages rows',
  );
  for (const c of report.checks) {
    if (c.name !== 'topic-rate-limited') assert.equal(c.status, 'pass', c.name);
  }
});

test('topic list truncates to five with a showing note', () => {
  const byTopic = Array.from({ length: 7 }, (_, i) => ({
    topic: `t${i}`,
    rateLimited: 7 - i,
  }));
  const report = diagnoseBusHealth(
    baseInput({ topicRateLimited: { total: 28, byTopic } }),
  );
  const result = check(report, 'topic-rate-limited');
  assert.match(result.detail, /\(showing 5 of 7 topic\(s\)\): topic "t0": 7 rate-limited/);
  assert.ok(!result.detail.includes('"t5"'));
  assert.ok(!result.detail.includes('"t6"'));
});

test('a single shed already warns; huge counts still only warn', () => {
  const single = diagnoseBusHealth(
    baseInput({
      topicRateLimited: { total: 1, byTopic: [{ topic: 'orders', rateLimited: 1 }] },
    }),
  );
  assert.equal(check(single, 'topic-rate-limited').status, 'warn');
  const huge = diagnoseBusHealth(
    baseInput({ topicRateLimited: { total: 1_000_000, byTopic: [] } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'topic-rate-limited').status, 'warn');
});

test('coexists with global-rate-limited and publish-rate-limited without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      topicRateLimited: { total: 1, byTopic: [{ topic: 'orders', rateLimited: 1 }] },
      globalRateLimited: { total: 2, configured: true },
      publishRateLimited: { publisherTotal: 3, keyTotal: 4 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'topic-rate-limited').status, 'warn');
  assert.equal(check(report, 'global-rate-limited').status, 'warn');
  assert.equal(check(report, 'publish-rate-limited').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      topicRateLimited: { total: 0, byTopic: [] },
      globalRateLimited: { total: 0, configured: false },
      publishRateLimited: { publisherTotal: 0, keyTotal: 0 },
    }),
  );
  assert.equal(check(clean, 'topic-rate-limited').status, 'pass');
  assert.equal(check(clean, 'global-rate-limited').status, 'pass');
  assert.equal(check(clean, 'publish-rate-limited').status, 'pass');
});

test('the check sits after dead-lettered-messages in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 58);
  assert.equal(
    names.indexOf('topic-rate-limited'),
    names.indexOf('dead-lettered-messages') + 1,
  );
  assert.equal(
    names.indexOf('throttled-messages'),
    names.indexOf('topic-rate-limited') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('throttled-messages') + 2,
  );
});

test('bus integration: a real per-topic shed warns, matches getStats, and does not auto-clear', async () => {
  const bus = new EventBus();
  try {
    const seen: unknown[] = [];
    bus.subscribe('orders', (msg) => seen.push(msg.payload));
    bus.setTopicRateLimit('orders', 1, { burst: 1 });
    const before = check(bus.exportBusHealth(), 'topic-rate-limited');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /0 publish\(es\)/);

    // Burst token admits the first publish; the second finds
    // the bucket empty and is shed (publish returns 0, never
    // fanned out, sequence number consumed).
    assert.equal(bus.publish('orders', 'first'), 1);
    assert.equal(bus.publish('orders', 'hunter2-shed'), 0);
    await flush();
    assert.deepEqual(seen, ['first']);
    assert.equal(bus.getStats().rateLimitedMessages, 1);
    assert.equal(
      bus.getStats().topics.find((row) => row.topic === 'orders')?.rateLimitedMessages,
      1,
    );

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'topic-rate-limited');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^topic rate-limited publishes since start: 1 publish\(es\) /);
    assert.match(result.detail, /topic "orders": 1 rate-limited$/);
    assert.ok(!result.detail.includes('hunter2'));
    assert.ok(!result.suggestion.includes('hunter2'));
    assert.match(result.suggestion, /setTopicRateLimit/);
    assert.match(result.suggestion, /rateLimitedMessages rows$/);

    // Clearing the rule admits again; the cumulative counter
    // (and the warning) stays.
    assert.equal(bus.clearTopicRateLimit('orders'), true);
    assert.equal(bus.publish('orders', 'third'), 1);
    await flush();
    assert.deepEqual(seen, ['first', 'third']);
    assert.equal(bus.getStats().rateLimitedMessages, 1);
    const after = check(bus.exportBusHealth(), 'topic-rate-limited');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /since start: 1 publish\(es\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: publishes under the limit pass as zero', async () => {
  const bus = new EventBus();
  try {
    bus.subscribe('orders', () => {});
    bus.setTopicRateLimit('orders', 100, { burst: 100 });
    assert.equal(bus.publish('orders', 'a'), 1);
    assert.equal(bus.publish('orders', 'b'), 1);
    await flush();
    assert.equal(bus.getStats().rateLimitedMessages, 0);
    const result = check(bus.exportBusHealth(), 'topic-rate-limited');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no topic rate-limited publishes: 0 publish(es) shed by a per-topic publish rate limit since start',
    );
  } finally {
    await bus.close();
  }
});
