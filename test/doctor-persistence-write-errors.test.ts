/**
 * Doctor `persistence-write-errors` check (EB-637): three persistence
 * lanes are best-effort by design — the publish-audit journal
 * (EB-138), the trace span archive (EB-167), and the external offset
 * store (EB-114) count failures in `getStats()` instead of throwing
 * into the publish/commit path. Those counters were invisible to the
 * health report, so a full disk or a dead offset store left
 * `exportBusHealth()` reporting healthy until a restart exposed the
 * audit-chain gaps / rolled-back offsets. This item consumes the four
 * counters in the diagnosis: any count above zero warns with per-lane
 * evidence, all zero (or the field absent on an old snapshot) passes.
 * Read-only: no write retry, no autoRemediate action.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import {
  diagnoseBusHealth,
  type DoctorInput,
  type PersistenceWriteErrorsInput,
} from '../src/doctor.ts';
import { PUBLISH_AUDIT_LIVE_NAME } from '../src/publishaudit.ts';
import type { OffsetStore } from '../src/offsetstore.ts';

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

/** All-zero counters unless overridden. */
function errors(
  overrides: Partial<PersistenceWriteErrorsInput> = {},
): PersistenceWriteErrorsInput {
  return {
    publishAuditWriteErrors: 0,
    traceArchiveWriteErrors: 0,
    traceArchiveCorruptLines: 0,
    offsetStoreWriteErrors: 0,
    ...overrides,
  };
}

const PASS_DETAIL =
  'no persistence write errors: publish-audit, trace-archive, and offset-store writes are all landing';

test('all counters zero passes', () => {
  const report = diagnoseBusHealth(baseInput({ persistenceWriteErrors: errors() }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'persistence-write-errors');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, PASS_DETAIL);
  assert.equal(result.suggestion, 'none');
});

test('an old snapshot without the field passes (absent means all zero)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'persistence-write-errors');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, PASS_DETAIL);
});

test('publish-audit write errors warn with journal evidence', () => {
  const report = diagnoseBusHealth(
    baseInput({ persistenceWriteErrors: errors({ publishAuditWriteErrors: 2 }) }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'persistence-write-errors');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /publish-audit journal: 2 write error\(s\)/);
  assert.doesNotMatch(result.detail, /trace-archive|offset store/);
  assert.match(result.suggestion, /publish-audit journal directory/);
  assert.match(result.suggestion, /getStats\(\)\.publishAuditWriteErrors/);
  for (const c of report.checks) {
    if (c.name !== 'persistence-write-errors') assert.equal(c.status, 'pass', c.name);
  }
});

test('trace-archive write errors warn with journal evidence', () => {
  const report = diagnoseBusHealth(
    baseInput({ persistenceWriteErrors: errors({ traceArchiveWriteErrors: 3 }) }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'persistence-write-errors');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /trace-archive journal: 3 write error\(s\)/);
  assert.doesNotMatch(result.detail, /publish-audit|offset store|corrupt/);
  assert.match(result.suggestion, /trace-archive journal directory/);
  assert.match(result.suggestion, /getStats\(\)\.traceArchiveWriteErrors/);
});

test('trace-archive corrupt lines warn on their own', () => {
  const report = diagnoseBusHealth(
    baseInput({ persistenceWriteErrors: errors({ traceArchiveCorruptLines: 1 }) }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'persistence-write-errors');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /trace-archive journal: 1 corrupt line\(s\) skipped on recovery/);
  assert.doesNotMatch(result.detail, /write error/);
  assert.match(result.suggestion, /corrupt line\(s\)/);
});

test('offset-store write errors warn: offsets are memory-only', () => {
  const report = diagnoseBusHealth(
    baseInput({ persistenceWriteErrors: errors({ offsetStoreWriteErrors: 4 }) }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'persistence-write-errors');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /offset store: 4 write error\(s\)/);
  assert.match(result.detail, /memory-only/);
  assert.doesNotMatch(result.detail, /publish-audit|trace-archive/);
  assert.match(result.suggestion, /offset store connectivity/);
  assert.match(result.suggestion, /getStats\(\)\.offsetStoreWriteErrors/);
});

test('all four lanes failing list every lane in one warn', () => {
  const report = diagnoseBusHealth(
    baseInput({
      persistenceWriteErrors: errors({
        publishAuditWriteErrors: 2,
        traceArchiveWriteErrors: 3,
        traceArchiveCorruptLines: 1,
        offsetStoreWriteErrors: 4,
      }),
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'persistence-write-errors');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /publish-audit journal: 2 write error\(s\)/);
  assert.match(result.detail, /trace-archive journal: 3 write error\(s\)/);
  assert.match(result.detail, /trace-archive journal: 1 corrupt line\(s\)/);
  assert.match(result.detail, /offset store: 4 write error\(s\)/);
  assert.match(result.suggestion, /publish-audit journal directory/);
  assert.match(result.suggestion, /trace-archive journal directory/);
  assert.match(result.suggestion, /offset store connectivity/);
});

test('bus integration: a throwing offset store warns exportBusHealth', () => {
  const bad: OffsetStore = {
    get: () => undefined,
    set: () => {
      throw new Error('redis down');
    },
  };
  const bus = new EventBus({ offsetStore: bad });
  assert.equal(check(bus.exportBusHealth(), 'persistence-write-errors').status, 'pass');
  bus.commitOffset('g', 't', 5); // must not throw; counted instead
  bus.commitOffset('g', 't', 6);
  assert.equal(bus.getStats().offsetStoreWriteErrors, 2);
  const report = bus.exportBusHealth();
  const result = check(report, 'persistence-write-errors');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /offset store: 2 write error\(s\)/);
  assert.equal(report.status, 'degraded');
});

test('bus integration: a publish-audit journal that stops landing warns', () => {
  const dir = mkdtempSync(join(tmpdir(), 'doctor-persist-'));
  const bus = new EventBus({ durableLogDir: dir, publishAudit: true });
  bus.subscribe('**', () => {});
  bus.publish('a.b', {});
  assert.equal(bus.getStats().publishAuditWriteErrors, 0);
  assert.equal(check(bus.exportBusHealth(), 'persistence-write-errors').status, 'pass');
  // Replace the live journal file with a directory of the same name:
  // every subsequent append fails (EISDIR) and is counted, never thrown.
  const live = join(dir, PUBLISH_AUDIT_LIVE_NAME);
  rmSync(live);
  mkdirSync(live);
  bus.publish('a.c', {});
  assert.equal(bus.getStats().publishAuditWriteErrors, 1);
  const report = bus.exportBusHealth();
  const result = check(report, 'persistence-write-errors');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /publish-audit journal: 1 write error\(s\)/);
  assert.equal(report.status, 'degraded');
});
