/**
 * Doctor `replay-throttled-subscribers` check
 * (EB-722): durable-log resume replay paused by the
 * replay rate limit (EB-164) is counted live in
 * `getStats().replayThrottled`, yet the doctor never
 * graded it, so a rate bound set too low or a durable
 * backlog too large — subscribers stuck in catch-up,
 * recovery unfinished, not yet at the live tail —
 * still left `exportBusHealth()` healthy. Distinct
 * from steady-state delivery pacing (shaped/ramping
 * subscribers, EB-709, deliberately ungraded) and from
 * `replay-failures` (EB-713: the pass already failed;
 * here it has not, it is only throttle-paused). Live
 * grading: any paused subscriber warns, never fails,
 * and self-clears once budget refills, replay resumes
 * and catches up, and the count returns to zero.
 * Absent passes (old snapshot). Read-only: replay
 * admission/budget semantics and `setReplayThrottle`
 * are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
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

/** Yields until the bus's scheduled microtask flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

function busWithLog(clock: { nowMs: number; now: () => number }) {
  const dir = mkdtempSync(join(tmpdir(), 'eb-doctor-replay-throttled-'));
  return new EventBus({ durableLogDir: dir, now: clock.now });
}

test('an absent summary passes (pre-EB-722 snapshot)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'replay-throttled-subscribers');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no replay-throttled subscribers: no replay throttle summary in this snapshot (the snapshot predates EB-722)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero paused subscribers pass with exact detail, including via assemble on a live bus', () => {
  const report = diagnoseBusHealth(baseInput({ replayThrottled: { count: 0 } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'replay-throttled-subscribers');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no replay-throttled subscribers: 0 subscription(s) paused by the replay rate limit — no durable resume replay is waiting for admission budget',
  );
  assert.equal(result.suggestion, 'none');

  const bus = new EventBus();
  bus.publish('t', 'v1');
  assert.equal(bus.getStats().replayThrottled, 0);
  assert.equal(check(bus.exportBusHealth(), 'replay-throttled-subscribers').status, 'pass');
});

test('paused subscribers warn degraded with exact detail and suggestion; huge counts still only warn', () => {
  const report = diagnoseBusHealth(baseInput({ replayThrottled: { count: 3 } }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'replay-throttled-subscribers');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '3 replay-throttled subscriber(s): durable-log resume replay is paused by the replay rate limit waiting for admission budget, so recovery is unfinished and the subscription(s) have not caught up to the live tail; distinct from steady-state delivery pacing (shaped/ramping subscribers, ungraded) and from replay-failures (the pass has not failed, it is only throttle-paused); live grading, not cumulative — it self-clears once budget refills, replay resumes and catches up, and the count returns to 0',
  );
  assert.equal(
    result.suggestion,
    'raise the replay rate bound via setReplayThrottle if it is set too low for the durable backlog, or investigate the durable backlog size feeding the resume replay; confirm via getStats().replayThrottled that the count returns to 0 as replay catches up',
  );
  for (const c of report.checks) {
    if (c.name !== 'replay-throttled-subscribers') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(baseInput({ replayThrottled: { count: 5_000_000 } }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'replay-throttled-subscribers').status, 'warn');
});

test('a real bus paused mid-replay degrades via assemble, without leaking the topic pattern', async () => {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = busWithLog(clock);
  for (let i = 0; i < 5; i++) bus.publish('secret-topic-xyz', i);
  const received: unknown[] = [];
  bus.subscribe('secret-topic-xyz', (msg) => received.push(msg.payload), {
    resumeFromSeq: 0,
    replayThrottle: { messagesPerSec: 10, burst: 2 },
  });
  assert.equal(bus.getStats().replayThrottled, 1);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'replay-throttled-subscribers');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^1 replay-throttled subscriber\(s\):/);
  assert.ok(!result.detail.includes('secret-topic-xyz'), 'detail must not carry the pattern');
  assert.ok(!result.suggestion.includes('secret-topic-xyz'), 'suggestion must not carry the pattern');
  await flush();
  assert.deepEqual(received, [0, 1]);
  bus.destroy?.();
});

test('the warning self-clears once replay catches up to the live tail', async () => {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = busWithLog(clock);
  for (let i = 0; i < 5; i++) bus.publish('t', i);
  const received: unknown[] = [];
  bus.subscribe('t', (msg) => received.push(msg.payload), {
    resumeFromSeq: 0,
    replayThrottle: { messagesPerSec: 10, burst: 2 },
  });
  assert.equal(check(bus.exportBusHealth(), 'replay-throttled-subscribers').status, 'warn');

  clock.nowMs += 200;
  bus.publish('zz', {});
  await flush();
  assert.equal(bus.getStats().replayThrottled, 1);
  assert.equal(check(bus.exportBusHealth(), 'replay-throttled-subscribers').status, 'warn');

  clock.nowMs += 100;
  bus.publish('zz', {});
  await flush();
  assert.deepEqual(received, [0, 1, 2, 3, 4]);
  assert.equal(bus.getStats().replayThrottled, 0);
  const report = bus.exportBusHealth();
  const result = check(report, 'replay-throttled-subscribers');
  assert.equal(result.status, 'pass');
  assert.match(result.detail, /^no replay-throttled subscribers: 0 subscription\(s\)/);
  bus.destroy?.();
});

test('multiple simultaneously paused subscribers still only warn, never fail', async () => {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = busWithLog(clock);
  for (let i = 0; i < 5; i++) bus.publish('t', i);
  for (let s = 0; s < 2; s++) {
    bus.subscribe('t', () => {}, {
      resumeFromSeq: 0,
      replayThrottle: { messagesPerSec: 10, burst: 2 },
    });
  }
  assert.equal(bus.getStats().replayThrottled, 2);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'replay-throttled-subscribers');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^2 replay-throttled subscriber\(s\):/);
  await flush();
  bus.destroy?.();
});

test('the check sits after state-store-evicted-keys, before blocked-subscribers, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 82);
  assert.equal(
    names.indexOf('replay-throttled-subscribers'),
    names.indexOf('state-store-evicted-keys') + 1,
  );
  assert.equal(names[names.indexOf('replay-throttled-subscribers') + 1], 'blocked-subscribers');
  assert.equal(names[names.length - 1], 'stream-join-emit-errors');
});
