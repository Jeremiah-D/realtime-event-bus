/**
 * Doctor `durable-log` check: root-log offload failures (EB-635).
 *
 * EB-588 taught `checkDurableLog` to warn on per-namespace
 * `offloadFailed`, but the root log's own counter was never read — and
 * `BusStats['durableLog']` did not even declare it, though the stats
 * spread has always carried it at runtime. A root log whose STS
 * credentials expired (every offload failing) left `exportBusHealth()`
 * reporting healthy. This item declares the root
 * `offloadUploaded?` / `offloadFailed?` fields (optional, so older
 * snapshots still type-check) and warns on any root failure count
 * above zero, same level as a namespace's — never `fail`, so corrupt
 * segments still own the hard grade. Still one `durable-log` check,
 * still read-only, no audit action, no new counter.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus, type BusStats } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';
import type { DurableTopicLog } from '../src/durablelog.ts';
import type { RemoteSegmentS3Client } from '../src/storage-s3.ts';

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
    bytes: 4096,
    segments: {},
    ...(namespaces === undefined ? {} : { namespaces }),
    ...overrides,
  };
}

/** The pre-EB-635 pass wording, for byte-identical assertions. */
const PASS_DETAIL = 'durable log healthy: 100 entries across 2 topic(s), no corrupt segments/lines/archives';

test('root offload failures warn and degrade, even with no namespaces', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({ offloadUploaded: 7, offloadFailed: 3 }),
  }));
  assert.equal(report.status, 'degraded');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'warn');
  assert.equal(
    checkResult.detail,
    'durable log integrity: root log: 3 failed offload(s) (100 entries across 2 topic(s))',
  );
});

test('root and namespace offload failures list side by side in one check', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({ offloadFailed: 2 }, { acme: nsRow({ offloadFailed: 4 }) }),
  }));
  assert.equal(report.status, 'degraded');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'warn');
  assert.match(checkResult.detail, /root log: 2 failed offload\(s\)/);
  assert.match(checkResult.detail, /namespace "acme": 4 failed offload\(s\)/);
  assert.match(checkResult.suggestion, /bucket permissions for the root log/);
  assert.match(checkResult.suggestion, /bucket permissions for "acme"/);
});

test('root offloadFailed 0 passes with byte-identical wording', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({ offloadUploaded: 9, offloadFailed: 0 }),
  }));
  assert.equal(report.status, 'healthy');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'pass');
  assert.equal(checkResult.detail, PASS_DETAIL);
  assert.equal(checkResult.suggestion, 'none');
});

test('absent root offload fields (older snapshot) pass like zero', () => {
  const row = durableLog();
  assert.equal('offloadFailed' in row, false);
  const report = diagnoseBusHealth(baseInput({ durableLog: row }));
  assert.equal(report.status, 'healthy');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'pass');
  assert.equal(checkResult.detail, PASS_DETAIL);
  assert.equal(checkResult.suggestion, 'none');
});

test('root corrupt segment still fails; the offload warning does not dilute it', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({ corruptSegments: 1, offloadFailed: 5 }),
  }));
  assert.equal(report.status, 'critical');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'fail');
  assert.match(checkResult.detail, /1 corrupt segment\(s\)/);
  assert.match(checkResult.detail, /root log: 5 failed offload\(s\)/);
});

test('the root-offload suggestion names root credentials and the stats row', () => {
  const report = diagnoseBusHealth(baseInput({
    durableLog: durableLog({ offloadFailed: 1 }),
  }));
  assert.equal(
    check(report, 'durable-log').suggestion,
    'check the STS credentials / bucket permissions for the root log and compare getStats().durableLog',
  );
});

test('getStats root row carries the offload counters at runtime', () => {
  const bus = new EventBus({ durableLogDir: mkdtempSync(join(tmpdir(), 'eb-doctor-root-')) });
  bus.publish('orders', { order: 1 });
  const stats = bus.getStats().durableLog!;
  assert.equal(stats.offloadUploaded, 0);
  assert.equal(stats.offloadFailed, 0);
});

/** `RemoteSegmentS3Client` whose uploads always fail (expired credentials). */
class FailingS3 implements RemoteSegmentS3Client {
  putObject(_key: string, _body: Uint8Array): void {
    throw new Error('remote unavailable');
  }

  getObject(_key: string): Uint8Array | undefined {
    return undefined;
  }

  headObject(_key: string): boolean {
    return false;
  }

  listObjects(_prefix: string): string[] {
    return [];
  }

  deleteObject(_key: string): void {}
}

async function waitFor(cond: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (cond()) return;
    if (Date.now() > deadline) throw new Error('timed out waiting for condition');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

test('exportBusHealth end-to-end: a root log failing every offload degrades', async () => {
  const bus = new EventBus({
    durableLogDir: mkdtempSync(join(tmpdir(), 'eb-doctor-root-fail-')),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3: new FailingS3(), retainLocalSegments: 0 },
  });
  const log = (bus as unknown as { durableLog: DurableTopicLog }).durableLog;
  for (let seq = 1; seq <= 5; seq += 1) {
    log.append({ seq, topic: 'orders', at: 1000 + seq, payload: seq });
  }
  await waitFor(() => log.stats().offloadFailed > 0);
  assert.ok(bus.getStats().durableLog!.offloadFailed! > 0);
  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const checkResult = check(report, 'durable-log');
  assert.equal(checkResult.status, 'warn');
  assert.match(checkResult.detail, /root log: [1-9]\d* failed offload\(s\)/);
  assert.match(checkResult.suggestion, /bucket permissions for the root log/);
});
