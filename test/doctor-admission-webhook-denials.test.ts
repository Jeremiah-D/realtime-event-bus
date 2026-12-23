/**
 * Doctor `admission-webhook-denials` check (EB-648): the external
 * admission webhook (EB-157) is a synchronous dependency on the
 * publish path. When the policy service is down and `failureMode`
 * is fail-closed, every publish is shed as a fault denial — counted
 * in `getStats().webhookDeniedMessages` / `.webhookErrorMessages`
 * but never graded by the doctor, so `exportBusHealth()` reported
 * healthy while all traffic was refused by a dependency that never
 * answered. Only the fault subset warns: explicit
 * `{"allowed": false}` denials are the policy working as configured
 * and pass however many there are. Cumulative, never auto-clears,
 * never fails. Counts only — never the webhook URL or headers.
 *
 * NOTE: the explicit-deny stub MUST run in a separate process. The
 * admission check blocks the main thread via `Atomics.wait`, which
 * would also block an in-process HTTP server's event loop.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import { createServer } from 'node:http';
import { mkdtempSync, writeFileSync } from 'node:fs';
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

/** A port that was just released, so connecting to it is refused. */
async function closedPort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  assert.ok(address !== null && typeof address === 'object');
  const { port } = address;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

/** Starts an always-deny webhook stub in a separate process. */
async function startDenyWebhook(): Promise<{ proc: ChildProcess; url: string }> {
  const script = `
const http = require('node:http');
const server = http.createServer((req, res) => {
  let data = '';
  req.on('data', (c) => { data += c; });
  req.on('end', () => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ allowed: false, reason: 'policy says no' }));
  });
});
server.listen(0, '127.0.0.1', () => {
  console.log('READY ' + server.address().port);
});
`;
  const dir = mkdtempSync(join(tmpdir(), 'webhook-stub-'));
  const scriptPath = join(dir, 'stub.cjs');
  writeFileSync(scriptPath, script);
  const proc = spawn(process.execPath, [scriptPath], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const url = await new Promise<string>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('stub did not start')), 10000);
    proc.stdout!.on('data', (chunk: Buffer) => {
      const m = chunk.toString().match(/READY (\d+)/);
      if (m) {
        clearTimeout(timer);
        resolve(`http://127.0.0.1:${m[1]}/admit-marker-path`);
      }
    });
    proc.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
  });
  return { proc, url };
}

async function stopWebhook(proc: ChildProcess): Promise<void> {
  proc.kill('SIGTERM');
  await new Promise<void>((resolve) => {
    const timer = setTimeout(resolve, 2000);
    proc.on('exit', () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

test('an old snapshot without the field passes (absent means pre-EB-648)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'admission-webhook-denials');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no admission webhook fault denials: no counters in this snapshot (it predates EB-648; live stats always carry them, all zero when no admission webhook is configured)',
  );
  assert.equal(result.suggestion, 'none');
});

test('double zero passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ admissionWebhook: { denied: 0, errors: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'admission-webhook-denials');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no admission webhook fault denials: 0 publish(es) denied by the admission webhook since start (0 explicit denials, 0 fault denials)',
  );
  assert.equal(result.suggestion, 'none');
});

test('pure explicit denials pass and the detail carries the count', () => {
  const report = diagnoseBusHealth(
    baseInput({ admissionWebhook: { denied: 7, errors: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'admission-webhook-denials');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no admission webhook fault denials: 7 publish(es) denied by the admission webhook since start, all explicit policy denials (0 fault denials) — the admission policy is answering and refusing, which is the webhook working as configured',
  );
  assert.equal(result.suggestion, 'none');
});

test('fault denials warn degraded with exact denied/errors/explicit counts', () => {
  const report = diagnoseBusHealth(
    baseInput({ admissionWebhook: { denied: 10, errors: 3 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'admission-webhook-denials');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'admission webhook fault denials since start: 10 publish(es) denied (3 fault denial(s) from timeouts, transport errors, or malformed responses under fail-closed, 7 explicit policy denial(s)) — the admission policy service may be down and fail-closed is shedding publishes it never decided on',
  );
  assert.match(result.suggestion, /admission webhook service availability/);
  assert.match(result.suggestion, /failureMode/);
  assert.match(result.suggestion, /getStats\(\)\.webhookDeniedMessages/);
  assert.match(result.suggestion, /getStats\(\)\.webhookErrorMessages$/);
  for (const c of report.checks) {
    if (c.name !== 'admission-webhook-denials') assert.equal(c.status, 'pass', c.name);
  }
});

test('errors equal to denied (every denial a fault) warns with zero explicit', () => {
  const report = diagnoseBusHealth(
    baseInput({ admissionWebhook: { denied: 4, errors: 4 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'admission-webhook-denials');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'admission webhook fault denials since start: 4 publish(es) denied (4 fault denial(s) from timeouts, transport errors, or malformed responses under fail-closed, 0 explicit policy denial(s)) — the admission policy service may be down and fail-closed is shedding publishes it never decided on',
  );
});

test('detail and suggestion never carry a URL, and huge counts still only warn', () => {
  const report = diagnoseBusHealth(
    baseInput({ admissionWebhook: { denied: 1_000_000, errors: 1_000_000 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'admission-webhook-denials');
  assert.equal(result.status, 'warn');
  assert.doesNotMatch(result.detail, /https?:\/\//);
  assert.doesNotMatch(result.suggestion, /https?:\/\//);
});

test('the check sits after outbox-relay-lag in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 48);
  assert.equal(
    names.indexOf('admission-webhook-denials'),
    names.indexOf('outbox-relay-lag') + 1,
  );
  assert.equal(
    names.indexOf('partition-coverage'),
    names.indexOf('admission-webhook-denials') + 1,
  );
});

test('bus integration: fail-closed bad endpoint sheds the publish, doctor warns', async (t) => {
  const port = await closedPort();
  const url = `http://127.0.0.1:${port}/admit-marker-path`;
  const bus = new EventBus({
    admissionWebhook: {
      url,
      timeoutMs: 2000,
      failureMode: 'fail-closed',
      headers: { authorization: 'Bearer doctor-test-header-marker' },
    },
  });
  t.after(() => bus.close());
  let received = 0;
  bus.subscribe('orders.**', () => {
    received += 1;
  });
  assert.equal(
    check(bus.exportBusHealth(), 'admission-webhook-denials').status,
    'pass',
  );
  assert.equal(bus.publish('orders.created', { id: 1 }), 0);
  assert.equal(received, 0);
  const stats = bus.getStats();
  assert.equal(stats.webhookDeniedMessages, 1);
  assert.equal(stats.webhookErrorMessages, 1);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'admission-webhook-denials');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /1 publish\(es\) denied \(1 fault denial\(s\)/);
  // Counts only: neither the endpoint nor the header value leaks.
  assert.doesNotMatch(JSON.stringify(report), /admit-marker-path/);
  assert.doesNotMatch(JSON.stringify(report), /doctor-test-header-marker/);
});

test('bus integration: explicit deny is the policy working, doctor stays pass', async (t) => {
  const { proc, url } = await startDenyWebhook();
  t.after(() => stopWebhook(proc));
  const bus = new EventBus({
    admissionWebhook: {
      url,
      headers: { authorization: 'Bearer doctor-test-header-marker' },
    },
  });
  t.after(() => bus.close());
  let received = 0;
  bus.subscribe('orders.**', () => {
    received += 1;
  });
  assert.equal(bus.publish('orders.created', { id: 1 }), 0);
  assert.equal(bus.publish('orders.created', { id: 2 }), 0);
  assert.equal(received, 0);
  const stats = bus.getStats();
  assert.equal(stats.webhookDeniedMessages, 2);
  assert.equal(stats.webhookErrorMessages, 0);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'healthy');
  const result = check(report, 'admission-webhook-denials');
  assert.equal(result.status, 'pass');
  assert.match(result.detail, /2 publish\(es\) denied/);
  assert.match(result.detail, /all explicit policy denials \(0 fault denials\)/);
  assert.doesNotMatch(JSON.stringify(report), /admit-marker-path/);
  assert.doesNotMatch(JSON.stringify(report), /doctor-test-header-marker/);
});
