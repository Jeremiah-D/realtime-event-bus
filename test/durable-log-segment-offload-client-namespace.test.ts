/**
 * Bus-level durable-log S3 offload client replacement, fanned out to
 * namespace child logs (EB-580), the namespace fan-out of
 * `setDurableLogSegmentOffloadClient` (EB-399).
 *
 * Swapping the client swaps the transport every offloaded log walks:
 * the root log and each namespace child log with offload installed
 * (EB-579) move to the new client together, so a child log's later
 * uploads and remote readbacks walk the new client — an expiring STS
 * credential rotated on the root log no longer leaves the child logs
 * uploading against the dead one, an endpoint migration no longer
 * leaves them writing the old bucket, and a dry-run rehearsal no
 * longer leaves them really uploading and trimming while the root log
 * only rehearses. A child log without offload has nothing to retune
 * and is skipped, not refused; a namespace registered after the swap
 * opens its child log with the live client already installed.
 * Audited as a single `durable_log_segment_offload_client_revised`
 * event whose `detail.namespaces` lists the fanned-out prefixes
 * (`[]` when the bus has no namespace child logs); the S3 client
 * itself never reaches the audit trail.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { DryRunS3Client, type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-ns-offload-client-'));

/** In-memory `RemoteSegmentS3Client` over a shared object store, with per-client call records. */
class SharedStoreS3 implements RemoteSegmentS3Client {
  readonly puts: string[] = [];
  readonly gets: string[] = [];
  private readonly store: Map<string, Uint8Array>;

  constructor(store: Map<string, Uint8Array>) {
    this.store = store;
  }

  putObject(key: string, body: Uint8Array): void {
    this.puts.push(key);
    this.store.set(key, Uint8Array.from(body));
  }

  getObject(key: string): Uint8Array | undefined {
    this.gets.push(key);
    const body = this.store.get(key);
    return body === undefined ? undefined : Uint8Array.from(body);
  }

  headObject(key: string): boolean {
    return this.store.has(key);
  }

  listObjects(prefix: string): string[] {
    return [...this.store.keys()].filter((k) => k.startsWith(prefix)).sort();
  }

  deleteObject(key: string): void {
    this.store.delete(key);
  }
}

/** Polls until `cond()` is true or the timeout elapses. */
async function waitFor(cond: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (cond()) return;
    if (Date.now() > deadline) throw new Error('timed out waiting for condition');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

const segmentFiles = (dir: string, ext: '.jsonl.gz' | '.jsonl.tmp') =>
  existsSync(dir) ? readdirSync(dir).filter((f) => f.endsWith(ext)) : [];

/** One namespace's child-log directory under the bus's durable-log dir. */
const childDir = (dir: string, namespace: string) =>
  join(dir, 'namespaces', encodeURIComponent(namespace));

/** The bus's root durable log (private field, reached the way the other durable-log revision tests reach it). */
const logOf = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog;

/** One namespace's child log. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

/** A bus with S3 offload enabled on its durable log. */
function offloadBus(store: Map<string, Uint8Array>, s3: RemoteSegmentS3Client, dir?: string): EventBus {
  return new EventBus({
    durableLogDir: dir ?? freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3, retainLocalSegments: 0 },
  });
}

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_segment_offload_client_revised' });

/** Appends 5 records to a log, then waits for the archive pass to seal the segment. */
async function archive(
  dir: string,
  log: DurableTopicLog,
  topic: string,
  fromSeq = 1,
): Promise<void> {
  for (let i = 0; i < 5; i += 1) {
    const seq = fromSeq + i;
    log.append({ seq, topic, at: 1000 + seq, payload: seq });
  }
  const prefix = `${encodeURIComponent(topic)}.seg-`;
  // Only the pending file's disappearance is waited on (along the
  // EB-399 helper): with retain 0 the offload pass trims the `.gz`
  // the moment it uploads, so requiring it to be present would race
  // the trim and time out.
  await waitFor(
    () => segmentFiles(dir, '.jsonl.tmp').filter((f) => f.startsWith(prefix)).length === 0,
  );
}

/** Archives one segment on a log and runs an offload pass over it. */
async function archiveAndOffload(
  dir: string,
  log: DurableTopicLog,
  topic: string,
  fromSeq = 1,
): Promise<void> {
  await archive(dir, log, topic, fromSeq);
  log.offloadNow();
}

/** The remote segment keys and the manifest key for a two-segment child log. */
const childKey1 = 'durable-log-offload/t1/t1%2Forders.seg-1-5.jsonl.gz';
const childKey2 = 'durable-log-offload/t1/t1%2Forders.seg-6-10.jsonl.gz';
const childManifestKey = 'durable-log-offload/t1/manifest.json';
/** The remote segment key for a one-segment root log. */
const rootKey1 = 'durable-log-offload/t.seg-1-5.jsonl.gz';

test('the child log next offload pass walks the new client; the old client sees nothing new', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, a, dir);
  bus.createNamespace('t1');
  const child = childLog(bus, 't1');
  await archiveAndOffload(childDir(dir, 't1'), child, 't1/orders', 1);
  assert.ok(a.puts.includes(childKey1));
  assert.ok(a.puts.includes(childManifestKey));
  assert.deepEqual(b.puts, []);

  bus.setDurableLogSegmentOffloadClient(b, 'ops-oncall');
  await archiveAndOffload(childDir(dir, 't1'), child, 't1/orders', 6);
  // The new segment uploads through B under the child's own key space;
  // A sees nothing new — and the old segment is not re-pushed (the
  // child manifest already knows it).
  assert.ok(b.puts.includes(childKey2));
  assert.ok(b.puts.includes(childManifestKey));
  assert.ok(!b.puts.includes(childKey1));
  assert.ok(!a.puts.includes(childKey2));
  assert.equal(bus.getDurableLogSegmentOffloadClientIsDryRun(), undefined);
  bus.close();
});

test('child remote readback walks the new client', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, a, dir);
  bus.createNamespace('t1');
  const child = childLog(bus, 't1');
  await archiveAndOffload(childDir(dir, 't1'), child, 't1/orders', 1);
  await archiveAndOffload(childDir(dir, 't1'), child, 't1/orders', 6);
  // Both segments are trimmed locally (retain 0) — the replay must pull.
  assert.deepEqual(segmentFiles(childDir(dir, 't1'), '.jsonl.gz'), []);

  bus.setDurableLogSegmentOffloadClient(b);
  const records = child.readSince('t1/orders', 0, { includeArchived: true });
  assert.deepEqual(
    records.map((r) => r.payload),
    [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
  );
  assert.ok(b.gets.includes(childKey1));
  assert.ok(b.gets.includes(childKey2));
  assert.ok(!a.gets.includes(childKey1));
  assert.ok(!a.gets.includes(childKey2));
  bus.close();
});

test('dry-run swap rehearses only on the child log too; swapping back resumes real uploads', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, a, dir);
  bus.createNamespace('t1');
  const child = childLog(bus, 't1');
  await archiveAndOffload(childDir(dir, 't1'), child, 't1/orders', 1);
  assert.ok(a.puts.includes(childKey1));
  assert.deepEqual(segmentFiles(childDir(dir, 't1'), '.jsonl.gz'), []);

  const dry = new DryRunS3Client();
  bus.setDurableLogSegmentOffloadClient(dry);
  assert.equal(bus.getDurableLogSegmentOffloadClientIsDryRun(), true);
  await archive(childDir(dir, 't1'), child, 't1/orders', 6);
  const rehearsed = child.offloadNow();
  // The rehearsal records the intended upload but performs nothing: A
  // sees no new segment, no manifest write, and the local copy stays.
  assert.deepEqual(rehearsed, { uploaded: 0, failed: 0, keys: [childKey2] });
  assert.ok(!a.puts.includes(childKey2));
  assert.ok(dry.operations.some((op) => op.op === 'put' && op.key === childKey2));
  assert.equal(
    dry.operations.some((op) => op.op === 'put' && op.key === childManifestKey),
    false,
  );
  assert.ok(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').some((f) => f.includes('.seg-6-10.')));

  bus.setDurableLogSegmentOffloadClient(a);
  assert.equal(bus.getDurableLogSegmentOffloadClientIsDryRun(), undefined);
  child.offloadNow();
  assert.ok(a.puts.includes(childKey2));
  assert.deepEqual(segmentFiles(childDir(dir, 't1'), '.jsonl.gz'), []);
  bus.close();
});

test('revision with no namespace behaves as EB-399; audit namespaces is []', () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const bus = offloadBus(store, a);
  const dry = new DryRunS3Client();
  bus.setDurableLogSegmentOffloadClient(dry, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, { isDryRun: true, oldIsDryRun: null, namespaces: [] });
  bus.close();
});

test('a single revision audit names the fanned-out namespaces; the client never reaches the audit', () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const bus = offloadBus(store, a);
  bus.createNamespace('a');
  bus.createNamespace('b');
  bus.setDurableLogSegmentOffloadClient(b, 'ops-oncall');

  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    isDryRun: null,
    oldIsDryRun: null,
    namespaces: ['a', 'b'],
  });
  assert.equal('s3' in (audit(bus)[0].detail as Record<string, unknown>), false);
  // No key-prefix material anywhere in the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes('durable-log-offload'), false);
  bus.close();
});

test('a child log without offload is skipped and the root log still swaps', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const dir = freshDir();
  // Rotation but no offload: the namespace opens its child log without
  // one. Offload is then installed on the root log only, straight on
  // the log — the bus-level install fan-out (EB-579) would never leave
  // a child behind, so this reaches past it to construct the gate case.
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  bus.createNamespace('t1');
  assert.equal(childLog(bus, 't1').currentSegmentOffload(), undefined);
  logOf(bus).installSegmentOffload({ s3: a, retainLocalSegments: 0 });

  bus.setDurableLogSegmentOffloadClient(b, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail.namespaces, []);
  // The child still has no offload at all; the root log moved.
  assert.equal(childLog(bus, 't1').currentSegmentOffload(), undefined);
  await archiveAndOffload(dir, logOf(bus), 't', 1);
  assert.ok(b.puts.includes(rootKey1));
  assert.ok(!a.puts.includes(rootKey1));
  bus.close();
});

test('a malformed client refuses and the root and child clients do not move; a later legal swap still succeeds', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, a, dir);
  bus.createNamespace('t1');
  const child = childLog(bus, 't1');
  // (A method-missing fixture must be a plain object: `delete` on a class
  // instance cannot remove a prototype method.)
  const missingGet: Record<string, unknown> = {
    putObject: () => {},
    headObject: () => false,
    listObjects: () => [],
    deleteObject: () => {},
  };
  for (const bad of [{}, missingGet, null, undefined]) {
    assert.throws(() => bus.setDurableLogSegmentOffloadClient(bad as never), RangeError);
  }
  assert.equal(audit(bus).length, 0);
  // The live clients are untouched: the next uploads still walk A.
  await archiveAndOffload(childDir(dir, 't1'), child, 't1/orders', 1);
  assert.ok(a.puts.includes(childKey1));
  assert.deepEqual(b.puts, []);

  bus.setDurableLogSegmentOffloadClient(b, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail.namespaces, ['t1']);
  await archiveAndOffload(childDir(dir, 't1'), child, 't1/orders', 6);
  assert.ok(b.puts.includes(childKey2));
  assert.ok(!a.puts.includes(childKey2));
  bus.close();
});

test('installing the same client is a no-op with no audit and the child log does not move', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, a, dir);
  bus.createNamespace('t1');
  const child = childLog(bus, 't1');
  bus.setDurableLogSegmentOffloadClient(a);
  bus.setDurableLogSegmentOffloadClient(a, 'ops-oncall');
  assert.equal(audit(bus).length, 0);
  assert.equal(bus.getDurableLogSegmentOffloadClientIsDryRun(), undefined);
  // The child log is still on the same client: its next upload walks A.
  await archiveAndOffload(childDir(dir, 't1'), child, 't1/orders', 1);
  assert.ok(a.puts.includes(childKey1));
  bus.close();
});

test('a namespace registered after the swap opens its child log with the new client', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, a, dir);
  bus.setDurableLogSegmentOffloadClient(b, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail.namespaces, []);

  bus.createNamespace('t2');
  assert.equal(childLog(bus, 't2').currentSegmentOffload()?.namespace, 't2');
  // No second revision audit: the later namespace opens with the live
  // client under the namespace registration's own audit.
  assert.equal(audit(bus).length, 1);

  await archiveAndOffload(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  assert.ok(b.puts.includes('durable-log-offload/t2/t2%2Forders.seg-1-5.jsonl.gz'));
  assert.ok(b.puts.includes('durable-log-offload/t2/manifest.json'));
  assert.deepEqual(a.puts, []);
  bus.close();
});
