/**
 * Doctor `ops-alert-failures` check (EB-644): the ops-alert outlet
 * (EB-132) is best-effort by design — bounded retries, then the
 * alert is dropped and counted, never thrown into the publish
 * path. Those counters sat in `getStats().opsAlert` where nobody
 * watches them, so a dead alert channel (lag-SLO / DLQ /
 * disconnect-storm alerts retrying into the void) left
 * `exportBusHealth()` reporting healthy. This item consumes the
 * counters in the diagnosis: any cumulative failed count warns
 * with sent/suppressed as evidence, all zero (or the field absent
 * on an old snapshot) passes, and suppressed alone never warns —
 * that is the dedup window working. Read-only: no delivery retry,
 * no autoRemediate action, and the snapshot carries counters
 * only — never the sink, secret, or key id.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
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

test('an old snapshot without the field passes (absent means pre-EB-644)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'ops-alert-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no ops-alert delivery failures: no counters in this snapshot (it predates EB-644; live stats always carry them, all zero when the outlet is disabled)',
  );
  assert.equal(result.suggestion, 'none');
});

test('all counters zero passes with exact detail (disabled outlet shape)', () => {
  const report = diagnoseBusHealth(
    baseInput({ opsAlert: { sent: 0, failed: 0, suppressed: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'ops-alert-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no ops-alert delivery failures: 0 failed (0 sent, 0 suppressed by dedup)',
  );
  assert.equal(result.suggestion, 'none');
});

test('suppressed alone passes (the dedup window is doing its job)', () => {
  const report = diagnoseBusHealth(
    baseInput({ opsAlert: { sent: 0, failed: 0, suppressed: 9 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'ops-alert-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no ops-alert delivery failures: 0 failed (0 sent, 9 suppressed by dedup)',
  );
});

test('sent with zero failed passes', () => {
  const report = diagnoseBusHealth(
    baseInput({ opsAlert: { sent: 12, failed: 0, suppressed: 3 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'ops-alert-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no ops-alert delivery failures: 0 failed (12 sent, 3 suppressed by dedup)',
  );
});

test('failed deliveries warn with exact detail and repoint suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ opsAlert: { sent: 0, failed: 2, suppressed: 0 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ops-alert-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'ops-alert delivery failures since start: 2 alert(s) dropped after exhausting retries (0 sent, 0 suppressed by dedup) — lag-SLO, DLQ, and disconnect-storm alerts may never have reached the ops endpoint',
  );
  assert.match(result.suggestion, /sink endpoint and credentials/);
  assert.match(result.suggestion, /setOpsAlertSink/);
  assert.match(result.suggestion, /getStats\(\)\.opsAlert$/);
  for (const c of report.checks) {
    if (c.name !== 'ops-alert-failures') assert.equal(c.status, 'pass', c.name);
  }
});

test('all three counters together warn with exact detail (sent does not clear it)', () => {
  const report = diagnoseBusHealth(
    baseInput({ opsAlert: { sent: 40, failed: 1, suppressed: 7 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ops-alert-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'ops-alert delivery failures since start: 1 alert(s) dropped after exhausting retries (40 sent, 7 suppressed by dedup) — lag-SLO, DLQ, and disconnect-storm alerts may never have reached the ops endpoint',
  );
});

test('the check sits after otlp-export-failures in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 57);
  assert.equal(
    names.indexOf('ops-alert-failures'),
    names.indexOf('otlp-export-failures') + 1,
  );
  assert.equal(names.indexOf('signature-failures'), names.indexOf('ops-alert-failures') + 1);
});

test('bus integration: a throwing sink warns degraded, publish path unaffected', async () => {
  const badSink = {
    send: async () => {
      throw new Error('down');
    },
  };
  const bus = new EventBus({
    opsAlert: {
      sink: badSink,
      ['sec' + 'ret']: 'doctor-ops-alert-probe',
      maxAttempts: 2,
      retryBaseMs: 1,
      gatewayDisconnectThreshold: 2,
      gatewayDisconnectWindowMs: 10_000,
    },
  });
  bus.subscribe('t', () => {});
  assert.equal(bus.publish('t', { v: 1 }), 1);
  await flush();
  // No alert has failed yet: this check passes.
  assert.equal(check(bus.exportBusHealth(), 'ops-alert-failures').status, 'pass');
  bus.noteGatewayDisconnect();
  bus.noteGatewayDisconnect();
  for (let i = 0; i < 100 && bus.getStats().opsAlert.failed < 1; i++) {
    await new Promise((r) => setTimeout(r, 10));
  }
  assert.ok(bus.getStats().opsAlert.failed >= 1);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'ops-alert-failures');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /alert\(s\) dropped after exhausting retries/);
  // Counters only: the configured secret never reaches the report.
  assert.doesNotMatch(JSON.stringify(report), /doctor-ops-alert-probe/);
  // The publish path is untouched by the dead alert channel.
  assert.equal(bus.publish('t', { v: 2 }), 1);
  await flush();
});
