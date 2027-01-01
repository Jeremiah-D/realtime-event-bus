/**
 * Doctor `ack-timeouts` check (EB-718): nack-reason
 * aggregation (EB-129) counts ack-timeout redeliveries per
 * reliable subscriber in `getStats().nackReasons`, yet the
 * doctor never graded them, so a consumer that never acks
 * within `ackTimeoutMs` — stuck handler, hung downstream,
 * or a timeout tighter than handler latency — was
 * redelivered by the ack-timeout timer again and again
 * while `exportBusHealth()` stayed healthy.
 * `dead-lettered-messages` grades only redeliveries
 * exhausted into the DLQ and `ack-latency-slo` only
 * deliveries that did ack, just late. Cumulative grading:
 * any ackTimeout total above zero warns, never fails, and
 * does not self-clear on recovery — a flat total is
 * history, a climbing one is ongoing. `handlerThrow` /
 * `explicitNack` redeliveries are normal retry signals and
 * are never graded. Rows carry id / pattern / count only
 * (at most five listed) — never payloads or message ids.
 * Read-only: ack-timeout, redelivery and DLQ semantics are
 * unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, type BusMessage, type Delivery } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));
const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** Runs enough flush rounds for a redelivery chain to play out. */
const settleRedeliveries = async (rounds = 16): Promise<void> => {
  for (let i = 0; i < rounds; i++) await flush();
};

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

test('an old snapshot without the field passes (absent means pre-EB-718)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'ack-timeouts');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no ack-timeout redeliveries: no rows in this snapshot (it predates EB-718; live stats always carry them, empty when no reliable subscriber has had a delivery requeued by the ack-timeout timer)',
  );
  assert.equal(result.suggestion, 'none');
});

test('empty rows pass with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ ackTimeouts: { total: 0, rows: [] } }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'ack-timeouts');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no ack-timeout redeliveries: no reliable subscriber has had a delivery requeued by the ack-timeout timer since start (handlerThrow and explicitNack redeliveries in getStats().nackReasons are normal retry signals and are not graded here)',
  );
  assert.equal(result.suggestion, 'none');
});

test('all-zero rows are not counted', () => {
  const report = diagnoseBusHealth(
    baseInput({
      ackTimeouts: {
        total: 0,
        rows: [
          { subscriberId: 'idle-1', pattern: 't', ackTimeout: 0 },
          { subscriberId: 'idle-2', pattern: 't', ackTimeout: 0 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'healthy');
  assert.equal(check(report, 'ack-timeouts').status, 'pass');
});

test('handlerThrow / explicitNack redeliveries alone pass via assemble', async () => {
  const bus = new EventBus();
  // One explicit nack and one handler throw, each dead-lettering on
  // the first redelivery (maxRedeliveries 0): nackReasons rows exist
  // with ackTimeout 0, so assemble must not grade them.
  const nacker = bus.subscribeReliable('nack-topic', (d: Delivery<BusMessage>) => d.nack(), {
    deadLetter: { maxRedeliveries: 0 },
    ackTimeoutMs: 60_000,
  });
  const thrower = bus.subscribeReliable(
    'throw-topic',
    () => {
      throw new Error('boom');
    },
    { deadLetter: { maxRedeliveries: 0 }, ackTimeoutMs: 60_000 },
  );
  bus.publish('nack-topic', 1);
  bus.publish('throw-topic', 1);
  await settleRedeliveries();

  const rows = bus.getStats().nackReasons;
  assert.equal(rows.length, 2);
  assert.ok(rows.every((row) => row.ackTimeout === 0));
  assert.ok(rows.some((row) => row.explicitNack === 1));
  assert.ok(rows.some((row) => row.handlerThrow === 1));
  assert.equal(check(bus.exportBusHealth(), 'ack-timeouts').status, 'pass');
  nacker.unsubscribe();
  thrower.unsubscribe();
});

test('ackTimeout rows warn degraded with exact detail and suggestion; huge totals still only warn', () => {
  const report = diagnoseBusHealth(
    baseInput({
      ackTimeouts: {
        total: 7,
        rows: [
          { subscriberId: 'stuck-1', pattern: 'orders.*', ackTimeout: 5 },
          { subscriberId: 'stuck-2', pattern: 'payments.*', ackTimeout: 2 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ack-timeouts');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '7 ack-timeout redelivery(ies) since start across 2 subscriber(s) — the ack-timeout timer requeued deliveries that were never acked within ackTimeoutMs, so a consumer may be stuck, a downstream dependency hung, or ackTimeoutMs may be tighter than handler latency; distinct from ack-latency-slo (deliveries that did ack, just late) and dead-lettered-messages (redeliveries exhausted into the DLQ); these are cumulative totals and do not clear when consumers recover, so watch whether the total keeps climbing (ongoing) or stays flat (history): subscriber "stuck-1" pattern "orders.*" 5 ack timeout(s); subscriber "stuck-2" pattern "payments.*" 2 ack timeout(s)',
  );
  assert.equal(
    result.suggestion,
    'check the listed consumer(s) for a stuck handler or hung downstream dependency, and compare ackTimeoutMs against handler p99 latency; use the handlerThrow / explicitNack columns in getStats().nackReasons as evidence only (normal retry signals, not graded here), and compare the ackTimeout total over time — a flat total is history, a climbing one is an ongoing redelivery storm',
  );
  for (const c of report.checks) {
    if (c.name !== 'ack-timeouts') {
      assert.equal(c.status, 'pass', c.name);
    }
  }

  const huge = diagnoseBusHealth(
    baseInput({
      ackTimeouts: {
        total: 100_000,
        rows: [{ subscriberId: 'stuck-1', pattern: 'orders.*', ackTimeout: 100_000 }],
      },
    }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'ack-timeouts').status, 'warn');
});

test('a reliable subscriber that never acks degrades via assemble once the timer requeues', async () => {
  const bus = new EventBus();
  const seen: Array<Delivery<BusMessage>> = [];
  const sub = bus.subscribeReliable(
    't',
    (d: Delivery<BusMessage>) => {
      seen.push(d); // never acks
    },
    { deadLetter: { maxRedeliveries: 100 }, ackTimeoutMs: 30 },
  );
  bus.publish('t', 'a');
  const deadline = Date.now() + 3000;
  while ((bus.getStats().nackReasons[0]?.ackTimeout ?? 0) < 1 && Date.now() < deadline) {
    await sleep(10);
  }
  assert.ok((bus.getStats().nackReasons[0]?.ackTimeout ?? 0) >= 1);
  assert.ok(seen.length >= 2, 'the ack-timeout timer redelivered the message');
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ack-timeouts');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /ack-timeout redelivery\(ies\) since start across 1 subscriber\(s\)/);
  assert.match(result.detail, new RegExp(`subscriber "${sub.id}" pattern "t" \\d+ ack timeout\\(s\\)`));
  for (const d of seen) d.ack();
  sub.unsubscribe();
  await flush();
});

test('after the eventual ack the cumulative total does not fall and still warns', async () => {
  const bus = new EventBus();
  let phase = 0;
  const sub = bus.subscribeReliable(
    't',
    (d: Delivery<BusMessage>) => {
      phase += 1;
      // Phase 1 never settles — the ack timeout requeues it.
      // Phase 2 acks synchronously, ending the chain, so exactly
      // one timer round can ever fire.
      if (phase >= 2) d.ack();
    },
    { deadLetter: { maxRedeliveries: 10 }, ackTimeoutMs: 30 },
  );
  bus.publish('t', 'a');
  const deadline = Date.now() + 3000;
  while ((bus.getStats().nackReasons[0]?.ackTimeout ?? 0) < 1 && Date.now() < deadline) {
    await sleep(10);
  }
  await settleRedeliveries();
  assert.equal(bus.getStats().nackReasons[0]?.ackTimeout, 1);
  const warned = check(bus.exportBusHealth(), 'ack-timeouts');
  assert.equal(warned.status, 'warn');
  assert.match(warned.detail, /^1 ack-timeout redelivery\(ies\) since start/);

  // Several ack-timeout periods pass with the delivery acked: the
  // cumulative total neither falls nor self-clears the warning.
  await sleep(100);
  assert.equal(bus.getStats().nackReasons[0]?.ackTimeout, 1);
  assert.equal(check(bus.exportBusHealth(), 'ack-timeouts').status, 'warn');
  sub.unsubscribe();
  await flush();
});

test('only subscribers with ackTimeout > 0 are listed', () => {
  const report = diagnoseBusHealth(
    baseInput({
      ackTimeouts: {
        total: 3,
        rows: [
          { subscriberId: 'calm', pattern: 't', ackTimeout: 0 },
          { subscriberId: 'hot', pattern: 't', ackTimeout: 3 },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ack-timeouts');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^3 ack-timeout redelivery\(ies\) since start across 1 subscriber\(s\)/);
  assert.match(result.detail, /subscriber "hot" pattern "t" 3 ack timeout\(s\)/);
  assert.doesNotMatch(result.detail, /calm/);
});

test('more than five timed-out subscribers list five and count the rest; still only warn', () => {
  const rows = Array.from({ length: 8 }, (_, i) => ({
    subscriberId: `sub-${i + 1}`,
    pattern: 't',
    ackTimeout: 2,
  }));
  const report = diagnoseBusHealth(
    baseInput({ ackTimeouts: { total: 16, rows } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ack-timeouts');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^16 ack-timeout redelivery\(ies\) since start across 8 subscriber\(s\)/);
  assert.match(result.detail, /subscriber "sub-5"/);
  assert.doesNotMatch(result.detail, /sub-6/);
  assert.match(result.detail, /; and 3 more$/);
});

test('the check sits after ack-latency-slo, before slow-admission (EB-719), in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 82);
  assert.equal(names.indexOf('ack-timeouts'), names.indexOf('ack-latency-slo') + 1);
  assert.equal(names.indexOf('slow-admission'), names.indexOf('ack-timeouts') + 1);
});
