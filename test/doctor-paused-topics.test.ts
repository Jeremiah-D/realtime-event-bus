/**
 * Doctor `paused-topics` check (EB-625): the active topic-pause rules
 * EB-88 snapshots into `getStats().pausedTopics` were invisible to the
 * health report — a forgotten shed-mode pause rejected publishes (and
 * burned a sequence number per refusal) while `exportBusHealth()`
 * still reported healthy. This item consumes the snapshot in the
 * diagnosis: any shed-mode rule fails, any queue-mode rule warns
 * (publishes held for the resume), a queue rule at its EB-401 buffer
 * bound fails (further publishes shed like shed mode), and no rules
 * (or the field absent on an old snapshot) passes. Grading reads the
 * live rules only — no new threshold, no autoRemediate auto-resume.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, type PausedTopicRule } from '../src/bus.ts';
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

/** One pause rule, shed mode unless overridden. */
function rule(overrides: Partial<PausedTopicRule> = {}): PausedTopicRule {
  return { topicPattern: 'orders', mode: 'shed', bufferedMessages: 0, ...overrides };
}

test('no paused topics passes', () => {
  const report = diagnoseBusHealth(baseInput({ pausedTopics: [] }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'paused-topics');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, 'no topics paused');
  assert.equal(result.suggestion, 'none');
});

test('an old snapshot without the field passes (absent means none paused)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'paused-topics');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, 'no topics paused');
});

test('a shed-mode pause fails and makes the overall report critical', () => {
  const report = diagnoseBusHealth(baseInput({ pausedTopics: [rule()] }));
  assert.equal(report.status, 'critical');
  const result = check(report, 'paused-topics');
  assert.equal(result.status, 'fail');
  assert.match(result.detail, /1 paused topic\(s\) shedding publishes/);
  assert.match(result.detail, /topic "orders": mode shed \(publishes are being rejected\)/);
  assert.match(result.suggestion, /resumeTopic/);
  assert.match(result.suggestion, /getStats\(\)\.pausedTopics/);
  for (const c of report.checks) {
    if (c.name !== 'paused-topics') assert.equal(c.status, 'pass', c.name);
  }
});

test('an unbounded queue-mode pause warns and degrades the overall report', () => {
  const report = diagnoseBusHealth(
    baseInput({ pausedTopics: [rule({ mode: 'queue', bufferedMessages: 3 })] }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'paused-topics');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /holding publishes for resume/);
  assert.match(result.detail, /topic "orders": mode queue, 3 buffered message\(s\)/);
});

test('a queue-mode pause below its buffer bound warns with occupancy', () => {
  const report = diagnoseBusHealth(
    baseInput({
      pausedTopics: [rule({ mode: 'queue', bufferedMessages: 2, maxBuffered: 5 })],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'paused-topics');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /mode queue, 2\/5 buffered message\(s\)/);
  assert.doesNotMatch(result.detail, /bound reached/);
});

test('a queue-mode pause at its buffer bound fails (further publishes shed)', () => {
  const report = diagnoseBusHealth(
    baseInput({
      pausedTopics: [rule({ mode: 'queue', bufferedMessages: 5, maxBuffered: 5 })],
    }),
  );
  assert.equal(report.status, 'critical');
  const result = check(report, 'paused-topics');
  assert.equal(result.status, 'fail');
  assert.match(result.detail, /shedding publishes/);
  assert.match(result.detail, /mode queue, 5\/5 buffered message\(s\) — buffer bound reached/);
});

test('mixed rules take the worst grade and list every rule', () => {
  const report = diagnoseBusHealth(
    baseInput({
      pausedTopics: [
        rule({ topicPattern: 'billing', mode: 'queue', bufferedMessages: 1 }),
        rule({ topicPattern: 'shipping', mode: 'shed' }),
      ],
    }),
  );
  assert.equal(report.status, 'critical');
  const result = check(report, 'paused-topics');
  assert.equal(result.status, 'fail');
  assert.match(result.detail, /topic "shipping": mode shed/);
  assert.match(result.detail, /topic "billing": mode queue, 1 buffered message\(s\)/);
});

test('bus integration: a real shed pause fails exportBusHealth, resume clears it', () => {
  const bus = new EventBus();
  bus.pauseTopic('orders');
  const paused = bus.exportBusHealth();
  const result = check(paused, 'paused-topics');
  assert.equal(result.status, 'fail');
  assert.match(result.detail, /topic "orders": mode shed/);
  assert.equal(paused.status, 'critical');
  assert.equal(bus.resumeTopic('orders'), true);
  const resumed = bus.exportBusHealth();
  assert.equal(check(resumed, 'paused-topics').status, 'pass');
  assert.equal(resumed.status, 'healthy');
});
