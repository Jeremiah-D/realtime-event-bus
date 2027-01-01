/**
 * Doctor `topic-subscriber-limit-saturation` check (EB-716):
 * the opt-in per-topic subscriber cap
 * (`setTopicMaxSubscribers`, EB-81) rejects new
 * subscribe-family registrations with `SubscriptionLimitError`
 * once live subscriptions reach the cap, while existing
 * subscribers keep receiving (lowering a cap never kicks
 * them). `getStats().topicSubscriberLimits` already carried
 * the per-rule rows, yet the doctor never graded saturation,
 * so a topic whose new consumers were being rejected left
 * `exportBusHealth()` healthy. Live family: any saturated
 * rule warns, never fails, and self-clears once an
 * unsubscribe frees a slot or the rule is raised/cleared;
 * rules below their cap are not graded. Rows carry rule /
 * cap / live count only (at most five listed), distinguishing
 * at-cap from over-cap after a lowering — never subscriber
 * ids or payloads. Read-only: cap semantics are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, SubscriptionLimitError } from '../src/bus.ts';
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

test('an old snapshot without the field passes (absent means pre-EB-716)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'topic-subscriber-limit-saturation');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no topic subscriber-limit saturation: no rows in this snapshot (it predates EB-716; live stats always carry them, empty when no setTopicMaxSubscribers rule is at its cap)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero saturated rows pass with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ topicSubscriberLimitSaturation: { count: 0, rows: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'topic-subscriber-limit-saturation');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no topic subscriber-limit saturation: no setTopicMaxSubscribers rule is at its cap (rules below their cap are not graded here, and tenant-quota or inflight saturation are graded by their own checks)',
  );
  assert.equal(result.suggestion, 'none');
});

test('a rule below its cap is not counted on a live bus', () => {
  const bus = new EventBus();
  bus.setTopicMaxSubscribers('orders.*', 3);
  const sub = bus.subscribe('orders.created', () => {});
  assert.deepEqual(bus.getStats().topicSubscriberLimits, [
    { rule: 'orders.*', maxSubscribers: 3, currentSubscribers: 1 },
  ]);
  const report = bus.exportBusHealth();
  assert.equal(check(report, 'topic-subscriber-limit-saturation').status, 'pass');
  assert.equal(report.status, 'healthy');
  sub.unsubscribe();
});

test('saturated rows warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({
      topicSubscriberLimitSaturation: {
        count: 2,
        rows: [
          { rule: 'orders.*', maxSubscribers: 2, currentSubscribers: 2 },
          { rule: 'ticks', maxSubscribers: 1, currentSubscribers: 3 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'topic-subscriber-limit-saturation');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '2 topic subscriber-limit rule(s) are saturated — live subscriptions have reached each setTopicMaxSubscribers cap, so new subscribe-family registrations matching each rule throw SubscriptionLimitError before registering while existing subscribers keep receiving (lowering a cap never kicks them); this grades per-topic subscriber-cap saturation only, distinct from tenant-quotas (tenant quota saturation) and inflight-saturation (per-subscriber unsettled slots): rule "orders.*" currentSubscribers 2 of maxSubscribers 2 (at cap); rule "ticks" currentSubscribers 3 of maxSubscribers 1 (over cap after lowering — existing subscribers kept)',
  );
  assert.equal(
    result.suggestion,
    'raise the cap via setTopicMaxSubscribers (or clear it via clearTopicMaxSubscribers) for the saturated rule(s) if the topic legitimately needs more consumers, or hunt the subscription storm or leaked subscriptions holding the slots; confirm via getStats().topicSubscriberLimits that currentSubscribers has dropped below maxSubscribers',
  );
  for (const c of report.checks) {
    if (c.name !== 'topic-subscriber-limit-saturation') {
      assert.equal(c.status, 'pass', c.name);
    }
  }
});

test('filling a cap on a live bus degrades via assemble and rejects new subscribers', () => {
  const bus = new EventBus();
  bus.setTopicMaxSubscribers('orders.*', 2);
  const a = bus.subscribe('orders.created', () => {});
  const b = bus.subscribe('orders.shipped', () => {});
  assert.throws(
    () => bus.subscribe('orders.cancelled', () => {}),
    SubscriptionLimitError,
  );
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'topic-subscriber-limit-saturation');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /rule "orders\.\*" currentSubscribers 2 of maxSubscribers 2 \(at cap\)/,
  );
  a.unsubscribe();
  b.unsubscribe();
});

test('saturation self-clears to pass once an unsubscribe frees a slot', () => {
  const bus = new EventBus();
  bus.setTopicMaxSubscribers('t', 1);
  const a = bus.subscribe('t', () => {});
  assert.equal(
    check(bus.exportBusHealth(), 'topic-subscriber-limit-saturation').status,
    'warn',
  );
  a.unsubscribe();
  const report = bus.exportBusHealth();
  assert.equal(check(report, 'topic-subscriber-limit-saturation').status, 'pass');
  assert.equal(report.status, 'healthy');
  // The freed slot accepts a new subscriber again.
  const b = bus.subscribe('t', () => {});
  b.unsubscribe();
});

test('lowering a cap below the live count warns over-cap and keeps existing subscribers', async () => {
  const bus = new EventBus();
  bus.setTopicMaxSubscribers('t', 3);
  const seen: number[] = [];
  const subs = [0, 1, 2].map(() =>
    bus.subscribe('t', (msg) => {
      seen.push(msg.payload as number);
    }),
  );
  bus.setTopicMaxSubscribers('t', 1);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'topic-subscriber-limit-saturation');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    /rule "t" currentSubscribers 3 of maxSubscribers 1 \(over cap after lowering — existing subscribers kept\)/,
  );
  // Existing subscribers are not kicked: all three still receive.
  bus.publish('t', 7);
  await flush();
  assert.deepEqual(seen, [7, 7, 7]);
  // New registrations are still rejected while over cap.
  assert.throws(() => bus.subscribe('t', () => {}), SubscriptionLimitError);
  for (const sub of subs) sub.unsubscribe();
});

test('only saturated rules are listed when others sit below their cap', () => {
  const report = diagnoseBusHealth(
    baseInput({
      topicSubscriberLimitSaturation: {
        count: 1,
        rows: [
          { rule: 'calm.*', maxSubscribers: 4, currentSubscribers: 1 },
          { rule: 'hot.*', maxSubscribers: 2, currentSubscribers: 2 },
          { rule: 'idle', maxSubscribers: 1, currentSubscribers: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'topic-subscriber-limit-saturation');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^1 topic subscriber-limit rule\(s\) are saturated/);
  assert.match(result.detail, /rule "hot\.\*" currentSubscribers 2 of maxSubscribers 2/);
  assert.doesNotMatch(result.detail, /calm/);
  assert.doesNotMatch(result.detail, /idle/);
});

test('more than five saturated rules list five and count the rest; still only warn', () => {
  const rows = Array.from({ length: 8 }, (_, i) => ({
    rule: `topic.${i + 1}`,
    maxSubscribers: 1,
    currentSubscribers: 1,
  }));
  const report = diagnoseBusHealth(
    baseInput({ topicSubscriberLimitSaturation: { count: rows.length, rows } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'topic-subscriber-limit-saturation');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^8 topic subscriber-limit rule\(s\) are saturated/);
  assert.match(result.detail, /rule "topic\.5" currentSubscribers 1 of maxSubscribers 1/);
  assert.doesNotMatch(result.detail, /topic\.6/);
  assert.match(result.detail, /; and 3 more$/);
});

test('the check sits after inflight-saturation, before ack-latency-slo (EB-717), in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 81);
  assert.equal(
    names.indexOf('topic-subscriber-limit-saturation'),
    names.indexOf('inflight-saturation') + 1,
  );
  assert.equal(
    names.indexOf('ack-latency-slo'),
    names.indexOf('topic-subscriber-limit-saturation') + 1,
  );
});
