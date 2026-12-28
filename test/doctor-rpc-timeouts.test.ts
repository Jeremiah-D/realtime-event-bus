/**
 * Doctor `rpc-timeouts` check (EB-710): request-reply RPC
 * (`requestResponse`, EB-178) counts timeouts and discarded
 * (late / duplicate / unknown) responses cumulatively in
 * `getStats().rpc`, but the doctor never graded them and
 * metrics/OTLP carry no rpc series — a dead responder, a
 * too-tight timeout, or duplicate responders left only rising
 * counters while `exportBusHealth()` reported healthy, and
 * once the waiters drained no live signal remained. Cumulative
 * family: timeouts + discardedResponses above zero warns,
 * never fails, and does not clear on recovery; the two
 * counters are reported separately with requests / responses /
 * pending as evidence, and pending alone passes (in-flight
 * waiters are normal). Counts only: correlation ids and
 * payloads never enter the report. Read-only: timeout,
 * settled-ring, and routing semantics are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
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

/** Yields until the bus's scheduled flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

test('an old snapshot without the field passes (absent means pre-EB-710)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'rpc-timeouts');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no RPC timeouts or discarded responses: no counters in this snapshot (it predates EB-710; live stats always carry them, all zero when no requestResponse call has timed out or had a response discarded)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero counters pass with exact detail and evidence', () => {
  const report = diagnoseBusHealth(
    baseInput({
      rpc: { timeouts: 0, discardedResponses: 0, requests: 12, responses: 12, pending: 0 },
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'rpc-timeouts');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no RPC timeouts or discarded responses: 0 requestResponse call(s) timed out and 0 response(s) discarded as late, duplicate, or unknown since start (12 request(s), 12 settled response(s), 0 pending)',
  );
  assert.equal(result.suggestion, 'none');
});

test('pending waiters alone pass: in-flight is not graded', () => {
  const report = diagnoseBusHealth(
    baseInput({
      rpc: { timeouts: 0, discardedResponses: 0, requests: 5, responses: 2, pending: 3 },
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'rpc-timeouts');
  assert.equal(result.status, 'pass');
  assert.match(result.detail, /3 pending\)$/);
});

test('timeouts alone warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({
      rpc: { timeouts: 4, discardedResponses: 0, requests: 10, responses: 6, pending: 0 },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'rpc-timeouts');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'RPC timeouts/discarded responses since start: 4 requestResponse call(s) timed out waiting for a response and 0 response(s) were discarded as late, duplicate, or unknown (10 request(s), 6 settled response(s), 0 pending) — a responder may be down or slower than the timeout, the timeout may be too tight, or duplicate responders may be answering the same request; these are cumulative totals, so they do not clear when responders recover',
  );
  assert.equal(
    result.suggestion,
    'check responder liveness and latency on the request topics, compare timeoutMs / setRpcDefaultTimeoutMs against responder p99, and look for duplicate responders answering one request; compare getStats().rpc over time — a flat total is history, a climbing one is ongoing',
  );
  for (const c of report.checks) {
    if (c.name !== 'rpc-timeouts') {
      assert.equal(c.status, 'pass', c.name);
    }
  }
});

test('discarded responses alone warn; large totals still only warn, never fail', () => {
  const discarded = diagnoseBusHealth(
    baseInput({
      rpc: { timeouts: 0, discardedResponses: 2, requests: 3, responses: 3, pending: 0 },
    }),
  );
  assert.equal(discarded.status, 'degraded');
  assert.equal(check(discarded, 'rpc-timeouts').status, 'warn');
  assert.match(check(discarded, 'rpc-timeouts').detail, /0 requestResponse call\(s\) timed out waiting for a response and 2 response\(s\)/);
  const many = diagnoseBusHealth(
    baseInput({
      rpc: { timeouts: 500, discardedResponses: 500, requests: 900, responses: 400, pending: 0 },
    }),
  );
  assert.equal(many.status, 'degraded');
  assert.equal(check(many, 'rpc-timeouts').status, 'warn');
});

test('the check sits after partition-coverage, before dormant-recurring-jobs, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 71);
  assert.equal(names.indexOf('rpc-timeouts'), names.indexOf('partition-coverage') + 1);
  assert.equal(names.indexOf('dormant-recurring-jobs'), names.indexOf('rpc-timeouts') + 1);
});

test('a real requestResponse timeout degrades exportBusHealth', async () => {
  const bus = new EventBus();
  try {
    bus.subscribe('rpc.silent', () => {});
    await assert.rejects(bus.requestResponse('rpc.silent', {}, { timeoutMs: 20 }));
    assert.equal(bus.getStats().rpc.timeouts, 1);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'rpc-timeouts');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /1 requestResponse call\(s\) timed out/);
    assert.match(result.detail, /0 response\(s\) were discarded/);
  } finally {
    await bus.close();
  }
});

test('a late response after timeout is counted as discarded in the report', async () => {
  const bus = new EventBus();
  try {
    let captured: Parameters<EventBus['reply']>[0] | undefined;
    bus.subscribe('rpc.slow', (msg) => {
      captured = msg;
    });
    await assert.rejects(bus.requestResponse('rpc.slow', {}, { timeoutMs: 20 }));
    assert.ok(captured);
    bus.reply(captured, 'too-late');
    await flush();
    await flush();
    assert.equal(bus.getStats().rpc.discardedResponses, 1);
    const result = check(bus.exportBusHealth(), 'rpc-timeouts');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /1 requestResponse call\(s\) timed out/);
    assert.match(result.detail, /1 response\(s\) were discarded/);
  } finally {
    await bus.close();
  }
});

test('a healthy request-reply round trip keeps the check passing', async () => {
  const bus = new EventBus();
  try {
    bus.subscribe('rpc.echo', (msg) => {
      bus.reply(msg, 'ok');
    });
    assert.equal(await bus.requestResponse('rpc.echo', {}, { timeoutMs: 1_000 }), 'ok');
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'healthy');
    const result = check(report, 'rpc-timeouts');
    assert.equal(result.status, 'pass');
    assert.match(result.detail, /\(1 request\(s\), 1 settled response\(s\), 0 pending\)/);
  } finally {
    await bus.close();
  }
});
