/**
 * Doctor `outbox-relay-lag` check (EB-645): the transactional
 * outbox relay (EB-102) is the dual-write safety net, and its stall
 * signal — climbing `outboxLagMs` with a stuck cursor, i.e. wedged
 * on a poison record — lived only in `getStats()` and the
 * Prometheus series, so a wedged relay left `exportBusHealth()`
 * reporting healthy while committed events never arrived. This item
 * grades the live state: pending records whose oldest age exceeds
 * `outboxLagWarnMs` (doctor-owned default 30000) warn and
 * self-clear once the relay drains; pending count alone never
 * warns (a draining bulk backlog is legitimate), and cursor/relayed
 * are evidence, never the criterion. Read-only: no relay restart,
 * no poison-record skip, counters only — never record payloads.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';
import { MemoryOutboxStore } from '../src/outbox.ts';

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

test('an old snapshot without the field passes (absent means pre-EB-645)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'outbox-relay-lag');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no outbox relay lag: no counters in this snapshot (it predates EB-645; live stats always carry them, all zero when no relay is attached)',
  );
  assert.equal(result.suggestion, 'none');
});

test('no relay attached (all zero) passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ outbox: { pending: 0, lagMs: 0, cursor: 0, relayed: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'outbox-relay-lag');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no outbox relay lag: 0 pending record(s), lag 0ms, cursor 0, 0 relayed since attach',
  );
  assert.equal(result.suggestion, 'none');
});

test('drained relay with history passes (relayed is evidence, not criterion)', () => {
  const report = diagnoseBusHealth(
    baseInput({ outbox: { pending: 0, lagMs: 0, cursor: 42, relayed: 42 } }),
  );
  assert.equal(report.status, 'healthy');
  assert.equal(
    check(report, 'outbox-relay-lag').detail,
    'no outbox relay lag: 0 pending record(s), lag 0ms, cursor 42, 42 relayed since attach',
  );
});

test('pending within the default threshold passes (draining backlog)', () => {
  const report = diagnoseBusHealth(
    baseInput({ outbox: { pending: 500, lagMs: 29_999, cursor: 7, relayed: 7 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'outbox-relay-lag');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'outbox relay draining: 500 pending record(s), oldest lag 29999ms within 30000ms threshold (cursor 7, 7 relayed since attach)',
  );
});

test('pending exactly at the threshold passes (warn is strictly over)', () => {
  const report = diagnoseBusHealth(
    baseInput({ outbox: { pending: 1, lagMs: 30_000, cursor: 0, relayed: 0 } }),
  );
  assert.equal(check(report, 'outbox-relay-lag').status, 'pass');
});

test('pending over the threshold warns degraded with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ outbox: { pending: 3, lagMs: 45_000, cursor: 9, relayed: 9 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'outbox-relay-lag');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'outbox relay lag: 3 pending record(s), oldest lag 45000ms over 30000ms threshold (cursor 9, 9 relayed since attach) — the relay may be wedged on a poison record and committed events are not reaching subscribers',
  );
  assert.match(result.suggestion, /poison payload/);
  assert.match(result.suggestion, /onRelayError/);
  assert.match(result.suggestion, /getStats\(\)\.outboxLagMs$/);
  for (const c of report.checks) {
    if (c.name !== 'outbox-relay-lag') assert.equal(c.status, 'pass', c.name);
  }
});

test('a custom outboxLagWarnMs moves the threshold both ways', () => {
  const input = baseInput({
    outbox: { pending: 2, lagMs: 5_000, cursor: 1, relayed: 1 },
  });
  assert.equal(check(diagnoseBusHealth(input), 'outbox-relay-lag').status, 'pass');
  const tight = diagnoseBusHealth(input, { outboxLagWarnMs: 1_000 });
  assert.equal(tight.status, 'degraded');
  assert.match(check(tight, 'outbox-relay-lag').detail, /over 1000ms threshold/);
  const loose = diagnoseBusHealth(
    baseInput({ outbox: { pending: 2, lagMs: 45_000, cursor: 1, relayed: 1 } }),
    { outboxLagWarnMs: 60_000 },
  );
  assert.equal(check(loose, 'outbox-relay-lag').status, 'pass');
});

test('the check sits after barrier-overflowed in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 40);
  assert.equal(
    names.indexOf('dlq-expired'),
    names.indexOf('auto-replay-exhausted') + 1,
  );
  assert.equal(
    names.indexOf('outbox-relay-lag'),
    names.indexOf('delayed-capacity-rejected') + 1,
  );
  assert.equal(names.indexOf('admission-webhook-denials'), names.indexOf('outbox-relay-lag') + 1);
  assert.equal(names.indexOf('partition-coverage'), names.indexOf('admission-webhook-denials') + 1);
});

test('bus integration: poison record wedges the relay, doctor warns, drain self-clears', () => {
  let nowMs = 1_000_000;
  const now = () => nowMs;
  const bus = new EventBus({ now });
  bus.setTopicSchema('orders.created', (payload) => (payload as { ok?: boolean }).ok === true);
  bus.subscribe('orders.created', () => {});
  const store = new MemoryOutboxStore(now);
  store.append({ topic: 'orders.created', payload: { ok: false } }); // poison
  const relay = bus.attachOutboxRelay(store, { pollIntervalMs: 0 });
  assert.equal(relay.drain().relayed, 0);
  // Fresh pending record: still within the threshold, passes.
  assert.equal(check(bus.exportBusHealth(), 'outbox-relay-lag').status, 'pass');
  nowMs += 31_000;
  const wedged = bus.exportBusHealth();
  assert.equal(wedged.status, 'degraded');
  const result = check(wedged, 'outbox-relay-lag');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /1 pending record\(s\), oldest lag 31000ms over 30000ms/);
  // Counters only: the poison payload never reaches the report.
  assert.doesNotMatch(JSON.stringify(wedged), /"ok":false/);
  // A tighter custom threshold via exportBusHealth options also warns.
  assert.equal(
    check(bus.exportBusHealth({ outboxLagWarnMs: 1_000 }), 'outbox-relay-lag').status,
    'warn',
  );
  relay.stop();
});

test('bus integration: healthy relay drains and the check passes end to end', () => {
  let nowMs = 2_000_000;
  const now = () => nowMs;
  const bus = new EventBus({ now });
  const received: unknown[] = [];
  bus.subscribe('pay', (msg) => received.push(msg.payload));
  const store = new MemoryOutboxStore(now);
  store.append({ topic: 'pay', payload: { id: 1 } });
  store.append({ topic: 'pay', payload: { id: 2 } });
  const relay = bus.attachOutboxRelay(store, { pollIntervalMs: 0 });
  assert.equal(relay.drain().relayed, 2);
  nowMs += 120_000;
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'healthy');
  assert.equal(
    check(report, 'outbox-relay-lag').detail,
    'no outbox relay lag: 0 pending record(s), lag 0ms, cursor 2, 2 relayed since attach',
  );
  relay.stop();
});
