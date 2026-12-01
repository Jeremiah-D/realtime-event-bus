/**
 * Doctor `durable-log` check: per-namespace offload failures and corrupt
 * child-log segments (EB-588).
 *
 * EB-584/EB-587 put per-namespace `offloadFailed` / `corruptSegments`
 * counters into `getStats().durableLog.namespaces`, but `checkDurableLog`
 * only read the root row — a tenant whose STS credentials expired (every
 * upload failing) or whose child log had a corrupt segment left
 * `exportBusHealth()` reporting healthy while that tenant was broken.
 * This item consumes the snapshot in the diagnosis: any namespace with
 * `corruptSegments > 0` fails (same level as a corrupt root segment,
 * pointing at `verifyNamespaceDurableLogSegmentChain` per EB-578), any
 * namespace with `offloadFailed > 0` warns (pointing at that namespace's
 * STS / bucket permissions). No new threshold: any count above zero
 * reports. Still one `durable-log` check, still read-only, no audit
 * action, no endpoint, no counter.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, type BusStats } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

type DurableLog = NonNullable<BusStats['durableLog']>;
type NamespaceRow = NonNullable<DurableLog['namespaces']>[string];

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

/** One per-namespace durable-log row, all counters zero unless overridden. */
function nsRow(overrides: Partial<NamespaceRow> = {}): NamespaceRow {
  return {
    offloadUploaded: 0,
    offloadFailed: 0,
    s3Readbacks: 0,
    s3ReadbackBytes: 0,
    s3ReadbackCacheHits: 0,
    topics: 0,
    entries: 0,
    segments: {},
    archived: 0,
    bytes: 0,
    retentionEvicted: 0,
    keyTtlEvicted: 0,
    corruptSegments: 0,
    ...overrides,
  };
}

/** A clean root durable-log row, optionally carrying namespace rows. */
function durableLog(
  overrides: Partial<DurableLog> = {},
  namespaces?: Record<string, NamespaceRow>,
): DurableLog {
  return {
    dir: '/tmp/dl',
    topics: 2,
    entries: 100,
    corruptLines: 0,
    keyCompaction: false,
    encrypted: false,
    retentionEvicted: 0,
    corruptArchives: 0,
    corruptSegments: 0,
    archived: 50,
    segments: {},
    ...(namespaces === undefined ? {} : { namespaces }),
    ...overrides,
  };
}

/** The pre-EB-588 pass wording, for byte-identical assertions. */
const PASS_DETAIL = 'durable log healthy: 100 entries across 2 topic(s), no corrupt segments/lines/archives';

test('a namespace with failed offloads warns even when the root log is green', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({}, { acme: nsRow({ offloadFailed: 3, entries: 12, topics: 1 }) }),
  }));
  assert.equal(report.status, 'degraded');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'warn');
  assert.match(checkResult.detail, /namespace "acme": 3 failed offload\(s\)/);
  assert.match(checkResult.suggestion, /STS credentials \/ bucket permissions for "acme"/);
  assert.match(checkResult.suggestion, /getStats\(\)\.durableLog\.namespaces/);
});

test('a namespace with a corrupt segment fails, overall critical', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({}, { acme: nsRow({ corruptSegments: 2, entries: 12, topics: 1 }) }),
  }));
  assert.equal(report.status, 'critical');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'fail');
  assert.match(checkResult.detail, /namespace "acme": 2 corrupt segment\(s\)/);
  assert.match(checkResult.suggestion, /verifyNamespaceDurableLogSegmentChain\("acme"\)/);
});

test('no namespaces registered: pass wording is byte-identical to before', () => {
  const report = diagnoseBusHealth(baseInput({ durableLog: durableLog() }));
  assert.equal(report.status, 'healthy');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'pass');
  assert.equal(checkResult.detail, PASS_DETAIL);
  assert.equal(checkResult.suggestion, 'none');
});

test('both namespace faults at once: fail wins and the detail lists both', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({}, {
      acme: nsRow({ corruptSegments: 1 }),
      globex: nsRow({ offloadFailed: 4 }),
    }),
  }));
  assert.equal(report.status, 'critical');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'fail');
  assert.match(checkResult.detail, /namespace "acme": 1 corrupt segment\(s\)/);
  assert.match(checkResult.detail, /namespace "globex": 4 failed offload\(s\)/);
  assert.match(checkResult.suggestion, /verifyNamespaceDurableLogSegmentChain\("acme"\)/);
  assert.match(checkResult.suggestion, /STS credentials \/ bucket permissions for "globex"/);
});

test('clean namespaces: pass wording is byte-identical to the no-namespace case', () => {
  const withNamespaces = diagnoseBusHealth(baseInput({
    durableLog: durableLog({}, { acme: nsRow({ entries: 12, topics: 1 }) }),
  }));
  const withoutNamespaces = diagnoseBusHealth(baseInput({ durableLog: durableLog() }));
  assert.equal(check(withNamespaces, 'durable-log').status, 'pass');
  assert.equal(check(withNamespaces, 'durable-log').detail, check(withoutNamespaces, 'durable-log').detail);
  assert.equal(check(withNamespaces, 'durable-log').detail, PASS_DETAIL);
});

test('exportBusHealth end-to-end: the same snapshot diagnoses the same way', () => {
  const bus = new EventBus({ durableLogDir: mkdtempSync(join(tmpdir(), 'eb-doctor-ns-')) });
  bus.createNamespace('t1');
  bus.publish('t1/orders', { order: 1 });
  bus.publish('t1/orders', { order: 2 });
  const live = bus.exportBusHealth();
  assert.equal(check(live, 'durable-log').status, 'pass');
  // The namespace row the snapshot carries is live, not all-zero.
  const stats = bus.getStats().durableLog!;
  assert.equal(stats.namespaces!.t1.entries, 2);
  // The same snapshot, fed to the pure function, grades identically.
  const replayed = diagnoseBusHealth(baseInput({ durableLog: stats }));
  assert.equal(check(replayed, 'durable-log').status, check(live, 'durable-log').status);
  assert.equal(check(replayed, 'durable-log').detail, check(live, 'durable-log').detail);
});
