/**
 * Durable-log S3 segment offload live enable, fanned out to namespace
 * child logs (EB-579), the namespace fan-out of `setDurableLogSegmentOffload`
 * (EB-571).
 *
 * Installing offload on a bus with namespaces installs the same client,
 * key prefix, retain count, and readback-cache bounds on every namespace
 * child log, each under its own namespace prefix — so a namespaced
 * topic's sealed segments upload under `<keyPrefix>/<namespace>/` with
 * their own remote manifest instead of staying local forever. The
 * namespace prefix is a correctness requirement: two logs sharing one
 * manifest key would overwrite each other's remote manifest. A
 * namespace registered after the install opens its child log with the
 * offload already installed. The install pre-checks every child log
 * before the root log installs, so an illegal option refuses with the
 * root and every child still unconfigured and a later valid call still
 * installs. A namespace registered before the durable log was enabled
 * has no child log and is silently skipped — its topics already fall
 * back to the root log, which the install covers. Once a child log has
 * offload, the EB-361 / EB-362 revisions follow to it, and its locally
 * trimmed segments read back from the remote with hash verification.
 * Audited as a single `durable_log_segment_offload_enabled` event
 * whose `detail.namespaces` lists the fanned-out prefixes (`[]` when
 * the bus has no namespace child logs); the S3 client itself never
 * reaches the audit trail.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { DryRunS3Client, type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-ns-offload-enable-'));

/** In-memory `RemoteSegmentS3Client` over a shared object store. */
class SharedStoreS3 implements RemoteSegmentS3Client {
  readonly puts: string[] = [];
  private readonly store: Map<string, Uint8Array>;

  constructor(store: Map<string, Uint8Array>) {
    this.store = store;
  }

  putObject(key: string, body: Uint8Array): void {
    this.puts.push(key);
    this.store.set(key, Uint8Array.from(body));
  }

  getObject(key: string): Uint8Array | undefined {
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

/** A bus with segment rotation but no offload. */
function rotationBus(dir?: string): EventBus {
  return new EventBus({
    durableLogDir: dir ?? freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
}

/** The bus's root durable log (private field, reached the way the other durable-log revision tests reach it). */
const logOf = (bus: EventBus) =>
  (bus as unknown as { durableLog: DurableTopicLog }).durableLog;

/** One namespace's child log. */
const childLog = (bus: EventBus, prefix: string) =>
  (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> })
    .namespaceLogs.get(prefix)!;

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_segment_offload_enabled' });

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
  await waitFor(
    () =>
      segmentFiles(dir, '.jsonl.tmp').filter((f) => f.startsWith(prefix)).length === 0 &&
      segmentFiles(dir, '.jsonl.gz').filter((f) => f.startsWith(prefix)).length > 0,
  );
}

/** The remote segment key and the manifest key for a one-segment child log. */
const childKey = 'bus-offload/t1/t1%2Forders.seg-1-5.jsonl.gz';
const childManifestKey = 'bus-offload/t1/manifest.json';
/** The remote segment key and the manifest key for a one-segment root log. */
const rootKey = 'bus-offload/t.seg-1-5.jsonl.gz';
const rootManifestKey = 'bus-offload/manifest.json';

test('install fans out to a namespace child log: the child sealed segment uploads under its own prefix with its own manifest', async () => {
  const store = new Map<string, Uint8Array>();
  const s3 = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = rotationBus(dir);
  bus.createNamespace('t1');
  await archive(dir, logOf(bus), 't');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders');
  assert.equal(store.has(childKey), false);
  assert.equal(store.has(rootKey), false);

  bus.setDurableLogSegmentOffload(
    { s3, keyPrefix: 'bus-offload', retainLocalSegments: 2 },
    'ops-oncall',
  );

  // The child log installed the same client, prefix, and bounds under
  // its own namespace — the root log's own namespace stays ''.
  assert.deepEqual(childLog(bus, 't1').currentSegmentOffload(), {
    keyPrefix: 'bus-offload',
    namespace: 't1',
    retainLocalSegments: 2,
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: 64 * 1024 * 1024,
    isDryRun: undefined,
  });
  assert.equal(logOf(bus).currentSegmentOffload()?.namespace, '');

  // The install armed the background pass on both logs: the child
  // segment lands under `<keyPrefix>/<ns>/`, the root segment under
  // the root key space, each with its own manifest.
  await waitFor(() => store.has(childKey) && store.has(rootKey));
  assert.ok(store.has(childManifestKey));
  assert.ok(store.has(rootManifestKey));
  // No un-namespaced copy of the child segment: the two key spaces
  // never collide.
  assert.equal(store.has('bus-offload/t1%2Forders.seg-1-5.jsonl.gz'), false);
  // The child manifest lists only the child topic; the root manifest
  // only the root topic.
  const childManifest = JSON.parse(
    Buffer.from(store.get(childManifestKey)!).toString('utf8'),
  ) as { segments: { topic: string }[] };
  assert.deepEqual(
    childManifest.segments.map((s) => s.topic),
    ['t1/orders'],
  );
  const rootManifest = JSON.parse(
    Buffer.from(store.get(rootManifestKey)!).toString('utf8'),
  ) as { segments: { topic: string }[] };
  assert.deepEqual(
    rootManifest.segments.map((s) => s.topic),
    ['t'],
  );
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail.namespaces, ['t1']);
  bus.close();
});

test('install with no namespace behaves as EB-571; audit namespaces is []', () => {
  const store = new Map<string, Uint8Array>();
  const s3 = new SharedStoreS3(store);
  const bus = rotationBus();
  bus.setDurableLogSegmentOffload({ s3, keyPrefix: 'bus-offload' }, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail.namespaces, []);
  assert.equal(logOf(bus).currentSegmentOffload()?.namespace, '');
  bus.close();
});

test('a namespace registered after the install opens its child log with offload; its sealed segments upload on the background pass', async () => {
  const store = new Map<string, Uint8Array>();
  const s3 = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = rotationBus(dir);
  bus.setDurableLogSegmentOffload({ s3, keyPrefix: 'bus-offload' }, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail.namespaces, []);

  bus.createNamespace('t1');
  assert.equal(childLog(bus, 't1').currentSegmentOffload()?.namespace, 't1');
  assert.equal(childLog(bus, 't1').currentSegmentOffload()?.keyPrefix, 'bus-offload');
  // No second enable audit: the later namespace opens with the live
  // offload under the namespace registration's own audit.
  assert.equal(audit(bus).length, 1);

  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders');
  await waitFor(() => store.has(childKey));
  assert.ok(store.has(childManifestKey));
  bus.close();
});

test('a namespace registered after the install opens with offload when the bus was constructed with it', async () => {
  const store = new Map<string, Uint8Array>();
  const s3 = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3, keyPrefix: 'bus-offload' },
  });
  bus.createNamespace('t1');
  assert.equal(childLog(bus, 't1').currentSegmentOffload()?.namespace, 't1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders');
  await waitFor(() => store.has(childKey));
  assert.ok(store.has(childManifestKey));
  bus.close();
});

test('a namespace registered before the durable log was enabled has no child log: the install skips it and its topics offload through the root log', async () => {
  const store = new Map<string, Uint8Array>();
  const s3 = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = new EventBus({});
  bus.createNamespace('early');
  bus.setDurableLog(dir);
  // The early namespace has no child log: it was registered before
  // the log existed, and `setDurableLog` does not backfill one.
  assert.equal(
    (bus as unknown as { namespaceLogs: Map<string, DurableTopicLog> }).namespaceLogs.get(
      'early',
    ),
    undefined,
  );
  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 });
  // Its topics fall back to the root log: sealing one there uploads
  // under the root key space.
  await archive(dir, logOf(bus), 'early/t');
  bus.setDurableLogSegmentOffload({ s3, keyPrefix: 'bus-offload' }, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail.namespaces, []);
  await waitFor(() => store.has('bus-offload/early%2Ft.seg-1-5.jsonl.gz'));
  assert.ok(store.has(rootManifestKey));
  bus.close();
});

test('illegal options refuse and the root and child logs stay unconfigured; a later valid call installs both', () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const bus = rotationBus();
  bus.createNamespace('t1');
  // (A method-missing fixture must be a plain object: `delete` on a class
  // instance cannot remove a prototype method.)
  const missingGet: Record<string, unknown> = {
    putObject: () => {},
    headObject: () => false,
    listObjects: () => [],
    deleteObject: () => {},
  };
  assert.throws(
    () => bus.setDurableLogSegmentOffload({ s3: missingGet as unknown as RemoteSegmentS3Client }),
    /segmentOffload\.s3 must be a RemoteSegmentS3Client/,
  );
  assert.throws(
    () => bus.setDurableLogSegmentOffload({ s3: good, keyPrefix: '' }),
    /keyPrefix must be a non-empty string/,
  );
  assert.throws(
    () => bus.setDurableLogSegmentOffload({ s3: good, retainLocalSegments: -1 }),
    /retainLocalSegments must be a non-negative integer/,
  );
  // The pre-check refused before the root log installed: neither log
  // is configured, so a later valid call still enables both.
  assert.equal(audit(bus).length, 0);
  assert.equal(logOf(bus).currentSegmentOffload(), undefined);
  assert.equal(childLog(bus, 't1').currentSegmentOffload(), undefined);

  bus.setDurableLogSegmentOffload({ s3: good, keyPrefix: 'bus-offload' });
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail.namespaces, ['t1']);
  assert.equal(childLog(bus, 't1').currentSegmentOffload()?.namespace, 't1');
  bus.close();
});

test('already-installed bus refuses reinstall; the child install is not repeated', () => {
  const store = new Map<string, Uint8Array>();
  const s3 = new SharedStoreS3(store);
  const bus = rotationBus();
  bus.createNamespace('t1');
  bus.setDurableLogSegmentOffload({ s3, keyPrefix: 'bus-offload' });
  assert.throws(
    () => bus.setDurableLogSegmentOffload({ s3: new SharedStoreS3(store) }),
    /already enabled/,
  );
  assert.equal(audit(bus).length, 1);
  assert.equal(childLog(bus, 't1').currentSegmentOffload()?.namespace, 't1');
  bus.close();
});

test('bus without rotation refuses; enabling rotation first (EB-566) then installing offload works — including the child log', () => {
  const store = new Map<string, Uint8Array>();
  const s3 = new SharedStoreS3(store);
  const bus = new EventBus({ durableLogDir: freshDir() });
  bus.createNamespace('t1');
  assert.throws(
    () => bus.setDurableLogSegmentOffload({ s3 }),
    /segmentOffload requires segmentRotation/,
  );
  assert.equal(audit(bus).length, 0);
  assert.equal(logOf(bus).currentSegmentOffload(), undefined);
  assert.equal(childLog(bus, 't1').currentSegmentOffload(), undefined);

  bus.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 });
  bus.setDurableLogSegmentOffload({ s3, keyPrefix: 'bus-offload' }, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail.namespaces, ['t1']);
  assert.equal(childLog(bus, 't1').currentSegmentOffload()?.namespace, 't1');
  bus.close();
});

test('dry-run install rehearses only on the child log too: keys are returned, nothing uploads, no manifest, no trim', async () => {
  const dir = freshDir();
  const dry = new DryRunS3Client();
  const bus = rotationBus(dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders');

  bus.setDurableLogSegmentOffload({ s3: dry, keyPrefix: 'bus-offload' }, 'ops-oncall');
  assert.equal(audit(bus)[0].detail.isDryRun, true);

  const result = childLog(bus, 't1').offloadNow();
  assert.deepEqual(result, { uploaded: 0, failed: 0, keys: [childKey] });
  assert.ok(dry.operations.some((op) => op.op === 'put' && op.key === childKey));
  assert.equal(
    dry.operations.some((op) => op.op === 'put' && op.key === childManifestKey),
    false,
  );
  assert.ok(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));
  bus.close();
});

test('EB-361/EB-362 revisions follow to the child log once offload is installed', () => {
  const store = new Map<string, Uint8Array>();
  const s3 = new SharedStoreS3(store);
  const bus = rotationBus();
  bus.createNamespace('t1');
  bus.setDurableLogSegmentOffload({ s3, keyPrefix: 'bus-offload' });
  assert.deepEqual(childLog(bus, 't1').currentReadbackCacheLimits(), {
    readbackCacheMaxSegments: 16,
    readbackCacheMaxBytes: 64 * 1024 * 1024,
  });
  assert.equal(childLog(bus, 't1').currentRetainLocalSegments(), Infinity);

  bus.setDurableLogReadbackCache({ readbackCacheMaxSegments: 2 }, 'ops-oncall');
  assert.equal(childLog(bus, 't1').currentReadbackCacheLimits()?.readbackCacheMaxSegments, 2);
  bus.setDurableLogRetainLocalSegments(1, 'ops-oncall');
  assert.equal(childLog(bus, 't1').currentRetainLocalSegments(), 1);
  bus.close();
});

test('a locally trimmed namespace segment reads back from the remote with hash verification', async () => {
  const store = new Map<string, Uint8Array>();
  const s3 = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = rotationBus(dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders');

  bus.setDurableLogSegmentOffload({ s3, keyPrefix: 'bus-offload', retainLocalSegments: 0 });
  // The install's background pass uploads the sealed segment and, with
  // retain 0, trims the local copy.
  await waitFor(
    () =>
      store.has(childKey) &&
      segmentFiles(childDir(dir, 't1'), '.jsonl.gz').filter((f) => f.includes('.seg-1-5.'))
        .length === 0,
  );
  assert.ok(store.has(childManifestKey));

  // The live file holds nothing: only the remote readback can serve it.
  assert.deepEqual(
    childLog(bus, 't1').readSince('t1/orders', 0).map((r) => r.seq),
    [],
  );
  assert.deepEqual(
    childLog(bus, 't1')
      .readSince('t1/orders', 0, { includeArchived: true })
      .map((r) => r.seq),
    [1, 2, 3, 4, 5],
  );
  bus.close();
});

test('a single enable audit names the fanned-out namespaces; the client never reaches the audit', () => {
  const store = new Map<string, Uint8Array>();
  const s3 = new SharedStoreS3(store);
  const bus = rotationBus();
  bus.createNamespace('a');
  bus.createNamespace('b');
  bus.setDurableLogSegmentOffload({ s3, keyPrefix: 'bus-offload' }, 'ops-oncall');

  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail.namespaces, ['a', 'b']);
  // The root log's own namespace is still recorded in place.
  assert.equal(audit(bus)[0].detail.namespace, '');
  assert.equal('s3' in (audit(bus)[0].detail as Record<string, unknown>), false);
  assert.equal(childLog(bus, 'a').currentSegmentOffload()?.namespace, 'a');
  assert.equal(childLog(bus, 'b').currentSegmentOffload()?.namespace, 'b');
  bus.close();
});
