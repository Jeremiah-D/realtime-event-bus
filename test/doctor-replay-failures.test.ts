/**
 * Doctor `replay-failures` check (EB-713): a durable-log resume
 * replay (`resumeFromSeq` / `resumeFromTime`, EB-71) that aborts
 * fail-closed part-way leaves `failed` + error on the
 * subscriber's `getStats().replayProgress` row, yet the doctor
 * never graded it — a subscriber that received only part of its
 * history reported healthy, and a throttled pass failing in a
 * later chunk has no caller to rethrow to, so without
 * `onReplayProgress` the abort was silent. Live family: any
 * failed row warns, never fails, and self-clears when the
 * subscriber unsubscribes; in-progress passes and deliberately
 * skipped records are not graded. Rows carry id / pattern /
 * counts / error only (at most five listed) — never payloads.
 * Read-only: replay fail-closed / throttle / progress-callback
 * semantics are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));
const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-doctor-replay-'));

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

test('an old snapshot without the field passes (absent means pre-EB-713)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'replay-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no failed durable-log replay passes: no rows in this snapshot (it predates EB-713; live stats always carry them, empty when no subscriber replay pass has aborted)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero failed rows pass with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ replayFailures: { count: 0, rows: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'replay-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no failed durable-log replay passes: every tracked resume replay finished or is still running (in-progress passes and deliberately skipped records are not graded here)',
  );
  assert.equal(result.suggestion, 'none');
});

test('failed rows warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({
      replayFailures: {
        count: 2,
        rows: [
          {
            subscriberId: 'sub-1',
            pattern: 'orders.*',
            total: 5,
            replayed: 2,
            skipped: 0,
            error: 'boom-filter',
          },
          {
            subscriberId: 'sub-2',
            pattern: 'ticks',
            total: 10,
            replayed: 4,
            skipped: 1,
            error: 'dictionary "d1" is not registered',
          },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'replay-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '2 subscriber(s) have a failed durable-log replay pass \u2014 the pass aborted fail-closed part-way, so each received only part of its history and the unreplayed remainder is a silent gap unless onReplayProgress was installed: subscriber "sub-1" pattern "orders.*" replayed 2 + skipped 0 of 5 (gap 3) error "boom-filter"; subscriber "sub-2" pattern "ticks" replayed 4 + skipped 1 of 10 (gap 5) error "dictionary "d1" is not registered"',
  );
  assert.equal(
    result.suggestion,
    'fix the abort cause named in each error (for example register the missing compression dictionary, or repair the durable log or the filter that threw), then unsubscribe the affected subscriber and re-subscribe it with resumeFromSeq / resumeFromTime so a fresh replay pass replaces the failed row \u2014 or leave it unsubscribed if the history is no longer needed; confirm via getStats().replayProgress that no failed row remains',
  );
  for (const c of report.checks) {
    if (c.name !== 'replay-failures') {
      assert.equal(c.status, 'pass', c.name);
    }
  }
});

test('more than five failed rows list five and count the rest; still only warn', () => {
  const rows = Array.from({ length: 8 }, (_, i) => ({
    subscriberId: `sub-${i + 1}`,
    pattern: `topic.${i + 1}`,
    total: 3,
    replayed: 1,
    skipped: 0,
    error: 'boom',
  }));
  const report = diagnoseBusHealth(
    baseInput({ replayFailures: { count: rows.length, rows } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'replay-failures');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^8 subscriber\(s\) have a failed/);
  assert.match(result.detail, /subscriber "sub-5" pattern "topic\.5"/);
  assert.doesNotMatch(result.detail, /sub-6/);
  assert.match(result.detail, /; and 3 more$/);
});

test('the check sits after slow-handler-invocations, before lag-forecast-alerts, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 82);
  assert.equal(names.indexOf('replay-failures'), names.indexOf('slow-handler-invocations') + 1);
  assert.equal(names.indexOf('lag-forecast-alerts'), names.indexOf('replay-failures') + 1);
});

test('a throttled replay failing in a later chunk degrades until unsubscribe', async () => {
  const clock = { nowMs: 1_000, now: () => clock.nowMs };
  const bus = new EventBus({ now: clock.now, durableLogDir: freshDir() });
  for (const payload of ['m1', 'm2', 'boom', 'm4', 'm5']) bus.publish('t', payload);
  const sub = bus.subscribe('t', () => {}, {
    resumeFromSeq: 0,
    replayThrottle: { messagesPerSec: 10, burst: 2 },
    filter: (payload) => {
      if (payload === 'boom') throw new Error('boom-filter');
      return true;
    },
  });
  // First chunk admitted synchronously; the pass is in progress
  // (not done, not failed) and must not be graded.
  const mid = bus.getStats().replayProgress[0];
  assert.deepEqual(
    { total: mid.total, replayed: mid.replayed, done: mid.done, failed: mid.failed },
    { total: 5, replayed: 2, done: false, failed: false },
  );
  assert.equal(check(bus.exportBusHealth(), 'replay-failures').status, 'pass');

  // Refill the bucket and flush: the later chunk hits the
  // throwing filter with no caller left to rethrow to.
  clock.nowMs += 200;
  bus.publish('zz', {});
  await flush();
  const row = bus.getStats().replayProgress[0];
  assert.equal(row.failed, true);
  assert.equal(row.error, 'boom-filter');
  const report = bus.exportBusHealth();
  const result = check(report, 'replay-failures');
  assert.equal(result.status, 'warn');
  assert.match(
    result.detail,
    new RegExp(
      `subscriber "${sub.id}" pattern "t" replayed 2 \\+ skipped 0 of 5 \\(gap 3\\) error "boom-filter"`,
    ),
  );

  // Live grading: unsubscribing removes the row and self-clears.
  sub.unsubscribe();
  assert.equal(bus.getStats().replayProgress.length, 0);
  assert.equal(check(bus.exportBusHealth(), 'replay-failures').status, 'pass');
  bus.destroy?.();
});

test('a completed replay with deliberately skipped records passes', async () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  for (let i = 0; i < 5; i += 1) bus.publish('t', i);
  const received: unknown[] = [];
  bus.subscribe('t', (msg) => received.push(msg.payload), {
    resumeFromSeq: 0,
    filter: (payload) => (payload as number) % 2 === 0,
  });
  const row = bus.getStats().replayProgress[0];
  assert.deepEqual(
    { total: row.total, replayed: row.replayed, skipped: row.skipped, done: row.done, failed: row.failed },
    { total: 5, replayed: 3, skipped: 2, done: true, failed: false },
  );
  const report = bus.exportBusHealth();
  assert.equal(check(report, 'replay-failures').status, 'pass');
  assert.equal(report.status, 'healthy');
  await flush();
  assert.deepEqual(received, [0, 2, 4]);
  bus.destroy?.();
});

test('a synchronous replay abort is graded from the surviving row', () => {
  const bus = new EventBus({ durableLogDir: freshDir() });
  for (const payload of ['m1', 'boom', 'm3']) bus.publish('t', payload);
  assert.throws(
    () =>
      bus.subscribe('t', () => {}, {
        resumeFromSeq: 0,
        filter: (payload) => {
          if (payload === 'boom') throw new Error('boom-filter');
          return true;
        },
      }),
    /boom-filter/,
  );
  const result = check(bus.exportBusHealth(), 'replay-failures');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /replayed 1 \+ skipped 0 of 3 \(gap 2\) error "boom-filter"/);
  bus.destroy?.();
});
