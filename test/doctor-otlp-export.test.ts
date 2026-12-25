/**
 * Doctor `otlp-export-failures` check (EB-642): both telemetry
 * exporters are best-effort by design — the span exporter (EB-105)
 * drops a batch whose POST failed and drop-oldests a full buffer,
 * the metrics exporter (EB-370) drops a snapshot whose POST failed;
 * neither retries. Those counters sat in `getStats()` where nobody
 * watches them, so an expired collector credential left
 * `exportBusHealth()` reporting healthy while observability itself
 * silently disappeared. This item consumes the counters in the
 * diagnosis: any cumulative failure warns with per-lane evidence,
 * all zero (or a lane absent / the field absent on an old snapshot)
 * passes, and buffered spans alone never warn. Read-only: no export
 * retry, no autoRemediate action, and the snapshot carries counters
 * only — never the endpoint, service name, or headers.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { EventBus } from '../src/bus.ts';
import {
  diagnoseBusHealth,
  type DoctorInput,
  type OtlpExportInput,
} from '../src/doctor.ts';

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

/** Both lanes configured, all counters zero unless overridden. */
function otlpExport(
  spans: Partial<NonNullable<OtlpExportInput['spans']>> = {},
  metrics: Partial<NonNullable<OtlpExportInput['metrics']>> = {},
): OtlpExportInput {
  return {
    spans: { failedSpans: 0, droppedSpans: 0, bufferedSpans: 0, ...spans },
    metrics: { failedExports: 0, lastExportAtMs: 0, ...metrics },
  };
}

const ABSENT_DETAIL =
  'no OTLP export failures: neither span nor metrics export is configured (or the snapshot predates EB-642; the two are indistinguishable)';

test('an old snapshot without the field passes (absent means not configured)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'otlp-export-failures');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, ABSENT_DETAIL);
  assert.equal(result.suggestion, 'none');
});

test('both lanes configured with all counters zero passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ otlpExport: otlpExport() }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'otlp-export-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no OTLP export failures: span export 0 failed, 0 dropped (0 buffered); metrics export 0 failed export(s)',
  );
  assert.equal(result.suggestion, 'none');
});

test('only one lane configured passes naming only that lane', () => {
  const report = diagnoseBusHealth(
    baseInput({
      otlpExport: { metrics: { failedExports: 0, lastExportAtMs: 5_000 } },
    }),
  );
  const result = check(report, 'otlp-export-failures');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, 'no OTLP export failures: metrics export 0 failed export(s)');
});

test('failed spans warn with span-lane evidence only', () => {
  const report = diagnoseBusHealth(
    baseInput({ otlpExport: otlpExport({ failedSpans: 3, bufferedSpans: 2 }) }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'otlp-export-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'OTLP export failures since start: span export: 3 span(s) dropped after failed export POST(s), 2 span(s) currently buffered',
  );
  assert.doesNotMatch(result.detail, /metrics export/);
  assert.match(result.suggestion, /collector reachability, credentials, and endpoint/);
  assert.match(result.suggestion, /getStats\(\)\.otlp$/);
  for (const c of report.checks) {
    if (c.name !== 'otlp-export-failures') assert.equal(c.status, 'pass', c.name);
  }
});

test('buffer-dropped spans warn on their own', () => {
  const report = diagnoseBusHealth(
    baseInput({ otlpExport: otlpExport({ droppedSpans: 7 }) }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'otlp-export-failures');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /7 span\(s\) dropped from a full buffer/);
  assert.doesNotMatch(result.detail, /failed export POST|metrics export/);
});

test('failed metrics exports warn with last-success evidence', () => {
  const report = diagnoseBusHealth(
    baseInput({ otlpExport: otlpExport({}, { failedExports: 4, lastExportAtMs: 9_000 }) }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'otlp-export-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'OTLP export failures since start: metrics export: 4 failed export(s) dropped, last successful export at 9000ms',
  );
  assert.doesNotMatch(result.detail, /span export/);
  assert.match(result.suggestion, /getStats\(\)\.otlpMetrics$/);
});

test('metrics that never exported successfully say so', () => {
  const report = diagnoseBusHealth(
    baseInput({ otlpExport: otlpExport({}, { failedExports: 1 }) }),
  );
  const result = check(report, 'otlp-export-failures');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /never exported successfully/);
});

test('all three failure counters warn side by side with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({
      otlpExport: otlpExport(
        { failedSpans: 2, droppedSpans: 5, bufferedSpans: 1 },
        { failedExports: 3, lastExportAtMs: 0 },
      ),
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'otlp-export-failures');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'OTLP export failures since start: span export: 2 span(s) dropped after failed export POST(s), 5 span(s) dropped from a full buffer, 1 span(s) currently buffered; metrics export: 3 failed export(s) dropped, never exported successfully',
  );
  assert.match(result.suggestion, /getStats\(\)\.otlp and getStats\(\)\.otlpMetrics$/);
});

test('buffered spans alone pass (awaiting flush is not a fault)', () => {
  const report = diagnoseBusHealth(
    baseInput({ otlpExport: otlpExport({ bufferedSpans: 42 }) }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'otlp-export-failures');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no OTLP export failures: span export 0 failed, 0 dropped (42 buffered); metrics export 0 failed export(s)',
  );
});

test('successful exports do not clear a cumulative failure warn', () => {
  const report = diagnoseBusHealth(
    baseInput({
      otlpExport: otlpExport(
        { failedSpans: 1, exportedSpans: 100 },
        { failedExports: 2, lastExportAtMs: 8_000, exportedMetrics: 50 },
      ),
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'otlp-export-failures');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /100 span\(s\) exported since start/);
  assert.match(result.detail, /50 metric data point\(s\) exported since start/);
});

test('the check sits after persistence-write-errors in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 60);
  assert.equal(
    names.indexOf('otlp-export-failures'),
    names.indexOf('persistence-write-errors') + 1,
  );
  assert.equal(names.indexOf('ops-alert-failures'), names.indexOf('otlp-export-failures') + 1);
});

/** Stub collector that always answers 500, like a rejecting gateway. */
function startFailingCollector(): { endpoint: Promise<string>; close: () => Promise<void> } {
  const server: Server = createServer((req, res) => {
    req.on('data', () => {});
    req.on('end', () => {
      res.writeHead(500, { 'content-type': 'application/json' });
      res.end('{}');
    });
  });
  const endpoint = new Promise<string>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address() as AddressInfo;
      resolve(`http://127.0.0.1:${addr.port}/v1/traces`);
    });
  });
  return {
    endpoint,
    close: () =>
      new Promise<void>((resolve, reject) => {
        server.close((err) => (err == null ? resolve() : reject(err)));
      }),
  };
}

test('bus integration: failed span and metrics POSTs warn, without leaking config', async () => {
  const collector = startFailingCollector();
  const endpoint = await collector.endpoint;
  const bus = new EventBus({
    trace: { sampleRate: 1 },
    otlp: {
      endpoint,
      flushIntervalMs: 60_000,
      serviceName: 'doctor-otlp-probe',
      headers: { Authorization: 'Bearer probe-token-642' },
    },
    otlpMetrics: { endpoint, flushIntervalMs: 60_000 },
  });
  try {
    bus.subscribe('t', () => {});
    bus.publish('t', 'a');
    await flush();
    // Buffered but not yet failed: still healthy on this check.
    const before = check(bus.exportBusHealth(), 'otlp-export-failures');
    assert.equal(before.status, 'pass');
    await bus.flushOtlp();
    await bus.flushOtlpMetrics();
    assert.ok((bus.getStats().otlp?.failedSpans ?? 0) > 0);
    assert.equal(bus.getStats().otlpMetrics?.failedExports, 1);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'otlp-export-failures');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /span export: \d+ span\(s\) dropped after failed export POST\(s\)/);
    assert.match(result.detail, /metrics export: 1 failed export\(s\) dropped/);
    // Counters only: no endpoint, service name, or credential leaks.
    assert.doesNotMatch(result.detail, /127\.0\.0\.1|doctor-otlp-probe|probe-token-642/);
    assert.doesNotMatch(result.suggestion, /127\.0\.0\.1|doctor-otlp-probe|probe-token-642/);
  } finally {
    await bus.close();
    await collector.close();
  }
});
