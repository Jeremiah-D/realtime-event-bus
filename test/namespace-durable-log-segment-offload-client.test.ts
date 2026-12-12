/**
 * Single-namespace durable-log S3 offload client revision (EB-619),
 * the single-namespace twin of `setDurableLogSegmentOffloadClient`
 * (EB-399).
 *
 * `reviseNamespaceDurableLogSegmentOffloadClient(namespace, s3, actor?)`
 * swaps the transport one namespace's child log uploads, manifest-reads,
 * and readbacks through — one tenant's credentials rotated, its
 * endpoint fault isolated, or a dry-run rehearsal run for it alone —
 * while the root log and every sibling namespace keep the bus-global
 * client. `undefined` clears the override back to the live global
 * client. A stored override pins the namespace against later global
 * swaps (along EB-606), survives delete + re-register, and is cleared
 * whole by a global disable (EB-585) or a fresh install (EB-571).
 * Both clients must serve the same bucket and key space; only the
 * credentials, the endpoint, or the dry-run brand may change. Audited
 * as `durable_log_namespace_segment_offload_client_revised` with only
 * the namespace and the two dry-run brands — never an endpoint or a
 * credential, and no getter returns the client itself.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { DryRunS3Client, type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-ns-offload-client-revise-'));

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
function offloadBus(s3: RemoteSegmentS3Client, dir?: string): EventBus {
  return new EventBus({
    durableLogDir: dir ?? freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3, retainLocalSegments: 0 },
  });
}

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({
    action: 'durable_log_namespace_segment_offload_client_revised',
  });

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

const t1Key1 = 'durable-log-offload/t1/t1%2Forders.seg-1-5.jsonl.gz';
const t1Key2 = 'durable-log-offload/t1/t1%2Forders.seg-6-10.jsonl.gz';
const t1ManifestKey = 'durable-log-offload/t1/manifest.json';
const t2Key1 = 'durable-log-offload/t2/t2%2Forders.seg-1-5.jsonl.gz';
const rootKey1 = 'durable-log-offload/t.seg-1-5.jsonl.gz';

test('target namespace uploads through the new client; sibling and root keep the old one', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(a, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');

  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', b, 'ops-oncall');
  await archiveAndOffload(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archiveAndOffload(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  await archiveAndOffload(dir, logOf(bus), 't', 1);

  assert.ok(b.puts.includes(t1Key1));
  assert.ok(b.puts.includes(t1ManifestKey));
  assert.ok(!a.puts.includes(t1Key1));
  assert.ok(a.puts.includes(t2Key1));
  assert.ok(a.puts.includes(rootKey1));
  assert.ok(!b.puts.includes(t2Key1));
  assert.ok(!b.puts.includes(rootKey1));
  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    namespace: 't1',
    isDryRun: null,
    oldIsDryRun: null,
  });
  bus.close();
});

test('dry-run override rehearses only that namespace; clearing it resumes real uploads', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(a, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  const child = childLog(bus, 't1');
  await archiveAndOffload(childDir(dir, 't1'), child, 't1/orders', 1);
  assert.ok(a.puts.includes(t1Key1));

  const dry = new DryRunS3Client();
  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', dry);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadClientIsDryRun('t1'), true);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadClientIsDryRun('t2'), undefined);
  await archive(childDir(dir, 't1'), child, 't1/orders', 6);
  const rehearsed = child.offloadNow();
  assert.deepEqual(rehearsed, { uploaded: 0, failed: 0, keys: [t1Key2] });
  assert.ok(!a.puts.includes(t1Key2));
  assert.ok(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').some((f) => f.includes('.seg-6-10.')));
  // The sibling keeps really uploading through the global client.
  await archiveAndOffload(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  assert.ok(a.puts.includes(t2Key1));

  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', undefined);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadClientIsDryRun('t1'), undefined);
  child.offloadNow();
  assert.ok(a.puts.includes(t1Key2));
  assert.deepEqual(
    audit(bus).map((e) => e.detail),
    [
      { namespace: 't1', isDryRun: true, oldIsDryRun: null },
      { namespace: 't1', isDryRun: null, oldIsDryRun: true },
    ],
  );
  bus.close();
});

test('undefined clears back to the live global client, not the one at override time', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const c = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(a, dir);
  bus.createNamespace('t1');

  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', b);
  // The global client moves on while t1 is pinned to b.
  bus.setDurableLogSegmentOffloadClient(c);
  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', undefined);
  await archiveAndOffload(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  assert.ok(c.puts.includes(t1Key1));
  assert.ok(!b.puts.includes(t1Key1));
  assert.ok(!a.puts.includes(t1Key1));
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadClients(), []);
  bus.close();
});

test('a global client swap skips the pinned namespace and its audit omits it', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const c = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(a, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');

  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', b);
  bus.setDurableLogSegmentOffloadClient(c, 'ops-oncall');
  const globalAudit = bus.getSubscriptionAudit({
    action: 'durable_log_segment_offload_client_revised',
  });
  assert.equal(globalAudit.length, 1);
  assert.deepEqual(globalAudit[0].detail, {
    isDryRun: null,
    oldIsDryRun: null,
    namespaces: ['t2'],
  });

  await archiveAndOffload(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archiveAndOffload(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  assert.ok(b.puts.includes(t1Key1));
  assert.ok(!c.puts.includes(t1Key1));
  assert.ok(c.puts.includes(t2Key1));
  bus.close();
});

test('delete and re-register re-applies the stored override client', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(a, dir);
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', b);
  // Deleted while still empty (a namespace with retained durable-log
  // entries refuses deletion), then re-registered: the stored
  // override survived, so the re-opened child log walks b, not the
  // bus-global a.
  bus.deleteNamespace('t1');
  bus.createNamespace('t1');
  await archiveAndOffload(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  assert.ok(b.puts.includes(t1Key1));
  assert.ok(!a.puts.includes(t1Key1));
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadClients(), [
    { namespace: 't1', isDryRun: undefined },
  ]);
  bus.close();
});

test('bad actor, bad prefix, unknown namespace, no child log, no offload, and an unusable client all refuse with no audit and no state change', () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);

  const noLog = new EventBus({});
  assert.throws(
    () => noLog.reviseNamespaceDurableLogSegmentOffloadClient('t1', b),
    /requires EventBusOptions.durableLogDir/,
  );

  const noOffload = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  noOffload.createNamespace('t1');
  assert.throws(
    () => noOffload.reviseNamespaceDurableLogSegmentOffloadClient('t1', b),
    /requires EventBusOptions.durableLogSegmentOffload/,
  );

  const bus = offloadBus(a);
  bus.createNamespace('t1');
  assert.throws(
    () => bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', b, ''),
    RangeError,
  );
  assert.throws(
    () => bus.reviseNamespaceDurableLogSegmentOffloadClient('', b, 'ops'),
    /namespace prefix must be a non-empty string/,
  );
  assert.throws(
    () => bus.reviseNamespaceDurableLogSegmentOffloadClient('nope', b, 'ops'),
    /unknown namespace "nope"/,
  );
  assert.throws(
    () =>
      bus.reviseNamespaceDurableLogSegmentOffloadClient(
        't1',
        {} as unknown as RemoteSegmentS3Client,
        'ops',
      ),
    /s3 must be a RemoteSegmentS3Client/,
  );
  assert.throws(
    () =>
      bus.reviseNamespaceDurableLogSegmentOffloadClient(
        't1',
        null as unknown as RemoteSegmentS3Client,
        'ops',
      ),
    /s3 must be a RemoteSegmentS3Client/,
  );

  // A namespace registered before the durable log was enabled has no
  // child log: its topics fall back to the root log, which the global
  // revision already covers, so the single-namespace revision refuses.
  const early = new EventBus({});
  early.createNamespace('early');
  early.setDurableLog(freshDir());
  early.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 });
  early.setDurableLogSegmentOffload({ s3: new SharedStoreS3(store) }, 'ops-oncall');
  assert.throws(
    () => early.reviseNamespaceDurableLogSegmentOffloadClient('early', b, 'ops'),
    /was registered before the durable log was enabled and has no child log/,
  );

  // Zero state change: no override stored, live brand untouched, no audit.
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadClients(), []);
  assert.equal(childLog(bus, 't1').currentOffloadClientIsDryRun(), undefined);
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(noLog).length, 0);
  assert.equal(audit(noOffload).length, 0);
  assert.equal(audit(early).length, 0);

  // A valid revision still works afterwards.
  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', b, 'ops');
  assert.equal(audit(bus).length, 1);
  bus.close();
  noLog.close();
  noOffload.close();
  early.close();
});

test('re-installing the stored override and clearing without an override are no-ops with no audit', () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const bus = offloadBus(a);
  bus.createNamespace('t1');
  bus.createNamespace('t2');

  bus.reviseNamespaceDurableLogSegmentOffloadClient('t2', undefined);
  assert.equal(audit(bus).length, 0);

  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', b);
  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', b);
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadClients(), [
    { namespace: 't1', isDryRun: undefined },
  ]);
  bus.close();
});

test('get and list expose only the dry-run brand, never the client object', () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const bus = offloadBus(a);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  bus.createNamespace('t3');

  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', new DryRunS3Client());
  bus.reviseNamespaceDurableLogSegmentOffloadClient('t2', b);
  const listed = bus.listNamespaceDurableLogSegmentOffloadClients();
  assert.deepEqual(listed, [
    { namespace: 't1', isDryRun: true },
    { namespace: 't2', isDryRun: undefined },
  ]);
  for (const row of listed) {
    assert.deepEqual(Object.keys(row).sort(), ['isDryRun', 'namespace']);
  }
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadClientIsDryRun('t1'), true);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadClientIsDryRun('t2'), undefined);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadClientIsDryRun('t3'), undefined);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadClientIsDryRun('nope'), undefined);
  bus.close();
});

test('a global disable clears every override; a fresh install starts namespaces on the installed client', async () => {
  const store = new Map<string, Uint8Array>();
  const a = new SharedStoreS3(store);
  const b = new SharedStoreS3(store);
  const c = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(a, dir);
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogSegmentOffloadClient('t1', b);
  assert.equal(bus.listNamespaceDurableLogSegmentOffloadClients().length, 1);

  bus.disableDurableLogSegmentOffload('ops-oncall');
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadClients(), []);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadClientIsDryRun('t1'), undefined);

  bus.setDurableLogSegmentOffload({ s3: c, retainLocalSegments: 0 }, 'ops-oncall');
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadClients(), []);
  await archiveAndOffload(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  assert.ok(c.puts.includes(t1Key1));
  assert.ok(!b.puts.includes(t1Key1));
  bus.close();
});
