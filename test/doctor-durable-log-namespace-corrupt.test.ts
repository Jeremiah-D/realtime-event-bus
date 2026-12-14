/**
 * Doctor `durable-log` check: per-namespace corrupt archives and
 * malformed lines (EB-636).
 *
 * The root log's `checkDurableLog` grading fails on `corruptArchives`
 * and warns on `corruptLines`, and EB-588 taught it the namespace
 * rows' `corruptSegments` / `offloadFailed` — but the namespace row
 * never carried the child log's `corruptArchives` / `corruptLines`
 * counters at all, even though the child log's own `stats()` has
 * both. A tenant whose archive files no longer decompress (data
 * unavailable for replay) or whose lines keep being skipped left
 * `exportBusHealth()` reporting healthy. This item carries the two
 * counters on the namespace row (0 with no child log, absent on
 * older snapshots reads as 0) and grades them at the root levels:
 * corrupt archives fail, malformed lines warn. Still one
 * `durable-log` check, still read-only, no audit action, no endpoint.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, type BusStats } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';
import type { DurableTopicLog } from '../src/durablelog.ts';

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
    keyTtlEvicted: 0,
    corruptArchives: 0,
    corruptSegments: 0,
    archived: 50,
    bytes: 0,
    segments: {},
    ...(namespaces === undefined ? {} : { namespaces }),
    ...overrides,
  };
}

/** The pre-EB-636 pass wording, for byte-identical assertions. */
const PASS_DETAIL = 'durable log healthy: 100 entries across 2 topic(s), no corrupt segments/lines/archives';

test('a namespace with corrupt archives fails, overall critical, even when the root log is green', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({}, { acme: nsRow({ corruptArchives: 2, entries: 12, topics: 1 }) }),
  }));
  assert.equal(report.status, 'critical');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'fail');
  assert.equal(
    checkResult.detail,
    'durable log integrity: namespace "acme": 2 corrupt archive(s) (100 entries across 2 topic(s))',
  );
  assert.match(checkResult.suggestion, /verifyNamespaceDurableLogSegmentChain\("acme"\)/);
  assert.match(checkResult.suggestion, /unavailable for replay/);
});

test('a namespace with malformed lines skipped warns, overall degraded', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({}, { acme: nsRow({ corruptLines: 3, entries: 12, topics: 1 }) }),
  }));
  assert.equal(report.status, 'degraded');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'warn');
  assert.equal(
    checkResult.detail,
    'durable log integrity: namespace "acme": 3 malformed line(s) skipped (100 entries across 2 topic(s))',
  );
  assert.match(checkResult.suggestion, /producer encoding for that namespace/);
  assert.match(checkResult.suggestion, /"acme"/);
});

test('both namespace faults at once: fail wins and the detail lists both', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({}, {
      acme: nsRow({ corruptArchives: 1, corruptLines: 4 }),
      globex: nsRow({ corruptLines: 2 }),
    }),
  }));
  assert.equal(report.status, 'critical');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'fail');
  assert.match(checkResult.detail, /namespace "acme": 1 corrupt archive\(s\)/);
  assert.match(checkResult.detail, /namespace "acme": 4 malformed line\(s\) skipped/);
  assert.match(checkResult.detail, /namespace "globex": 2 malformed line\(s\) skipped/);
  assert.match(checkResult.suggestion, /verifyNamespaceDurableLogSegmentChain\("acme"\)/);
  assert.match(checkResult.suggestion, /producer encoding/);
});

test('root and namespace corruption side by side: both rows report', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog(
      { corruptArchives: 2, corruptLines: 5 },
      { acme: nsRow({ corruptArchives: 1, corruptLines: 3 }) },
    ),
  }));
  assert.equal(report.status, 'critical');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'fail');
  assert.match(checkResult.detail, /2 corrupt archive\(s\)/);
  assert.match(checkResult.detail, /5 malformed line\(s\) skipped/);
  assert.match(checkResult.detail, /namespace "acme": 1 corrupt archive\(s\)/);
  assert.match(checkResult.detail, /namespace "acme": 3 malformed line\(s\) skipped/);
});

test('both counters zero: pass wording is byte-identical to before', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({}, { acme: nsRow({ corruptArchives: 0, corruptLines: 0, entries: 12, topics: 1 }) }),
  }));
  assert.equal(report.status, 'healthy');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'pass');
  assert.equal(checkResult.detail, PASS_DETAIL);
  assert.equal(checkResult.suggestion, 'none');
});

test('an older snapshot without the two fields passes with the same wording', () => {
  // nsRow() omits corruptArchives/corruptLines entirely — the shape a
  // snapshot taken before EB-636 carries. Absent must read as 0.
  const row = nsRow({ entries: 12, topics: 1 });
  assert.equal('corruptArchives' in row, false);
  assert.equal('corruptLines' in row, false);
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({}, { acme: row }),
  }));
  assert.equal(report.status, 'healthy');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'pass');
  assert.equal(checkResult.detail, PASS_DETAIL);
  assert.equal(checkResult.suggestion, 'none');
});

test('getStats namespace rows carry both counters at runtime; no child log reports 0', () => {
  const dir = mkdtempSync(join(tmpdir(), 'eb-doctor-ns-corrupt-'));
  const bus = new EventBus({ durableLogDir: dir });
  bus.createNamespace('t1');
  bus.publish('t1/orders', { order: 1 });
  const row = bus.getStats().durableLog!.namespaces!.t1;
  assert.equal(row.corruptArchives, 0);
  assert.equal(row.corruptLines, 0);

  // A namespace registered before the durable log was enabled has no
  // child log — its row still carries both counters, as 0.
  const early = new EventBus({});
  early.createNamespace('t2');
  early.setDurableLog(mkdtempSync(join(tmpdir(), 'eb-doctor-ns-corrupt-early-')));
  const earlyRow = early.getStats().durableLog!.namespaces!.t2;
  assert.equal(earlyRow.corruptArchives, 0);
  assert.equal(earlyRow.corruptLines, 0);
});

test('exportBusHealth end-to-end: a real corrupt child-log archive fails the check', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'eb-doctor-ns-corrupt-live-'));
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 2 },
  });
  bus.createNamespace('t1');
  bus.publish('t1/orders', { order: 1 });
  bus.publish('t1/orders', { order: 2 });
  const childDir = join(dir, 'namespaces', encodeURIComponent('t1'));
  // Wait for the archive pass to seal the child segment.
  const deadline = Date.now() + 5000;
  let gzName: string | undefined;
  for (;;) {
    gzName = existsSync(childDir)
      ? readdirSync(childDir).find((f) => f.endsWith('.jsonl.gz'))
      : undefined;
    if (gzName !== undefined) break;
    if (Date.now() > deadline) throw new Error('timed out waiting for child archive');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  // Corrupt the archive the way a torn write would: no checksum
  // sidecar, bytes that are not gzip. The archived read skips and
  // counts it in the child log's corruptArchives.
  unlinkSync(join(childDir, `${gzName}.sha256`));
  writeFileSync(join(childDir, gzName), 'this is not gzip data');
  const childLog = (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get('t1')!;
  assert.deepEqual(childLog.readSince('t1/orders', 0, { includeArchived: true }), []);
  assert.equal(childLog.stats().corruptArchives, 1);

  const stats = bus.getStats().durableLog!;
  assert.equal(stats.corruptArchives, 0);
  assert.equal(stats.namespaces!.t1.corruptArchives, 1);
  assert.equal(stats.namespaces!.t1.corruptLines, 0);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'critical');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'fail');
  assert.match(checkResult.detail, /namespace "t1": 1 corrupt archive\(s\)/);
  assert.match(checkResult.suggestion, /verifyNamespaceDurableLogSegmentChain\("t1"\)/);
});
