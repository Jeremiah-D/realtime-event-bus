/**
 * Single-namespace durable-log S3 offload key-prefix live revision (EB-586).
 *
 * `reviseNamespaceDurableLogSegmentOffloadKeyPrefix(namespace, keyPrefix, actor?)`
 * moves the remote key space one namespace's sealed segments upload under from
 * the old prefix to the new one — so one tenant's cold-storage prefix can be
 * reorganised without restarting the bus and without moving the root log or
 * any sibling namespace. Only that child log's prefix moves: the S3 client,
 * namespace, `retainLocalSegments`, readback-cache bounds, and segment rotation
 * are untouched, and segments already uploaded are not re-pushed — the manifest
 * moves with the revision (read from the old key, written to the new key before
 * the live prefix switches), so the next pass finds the old segments already
 * listed. The uploaded segment objects stay at their old keys — not re-uploaded,
 * not deleted — and their manifest entries keep the old full keys, so readback
 * walks the manifest-recorded key and a locally-trimmed segment uploaded before
 * the revision still replays from its old key, while segments sealed after the
 * revision upload under the new prefix, keeping the child's own namespace suffix.
 * The old manifest key is left in place as a stale snapshot, never updated
 * again. The revision is a no-op with no audit when the prefix is unchanged,
 * refuses fail-closed with no durable log, an unknown namespace, a namespace
 * with no child log, a child log without offload, or an illegal prefix, and is
 * audited as `durable_log_namespace_segment_offload_key_prefix_revised`
 * (`{ namespace, previous, current }` — only the namespace and the two
 * prefixes, never a key).
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { DryRunS3Client, type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-offload-key-prefix-namespace-'));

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

/** `RemoteSegmentS3Client` whose uploads always fail (remote outage), recording attempts. */
class FailingS3 implements RemoteSegmentS3Client {
  readonly attempts: string[] = [];

  putObject(key: string, _body: Uint8Array): void {
    this.attempts.push(key);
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
  bus.getSubscriptionAudit({ action: 'durable_log_namespace_segment_offload_key_prefix_revised' });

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
  // EB-580 helper): with retain 0 the offload pass trims the `.gz`
  // the moment it uploads, so requiring it to be present would race
  // the trim and time out.
  await waitFor(
    () => segmentFiles(dir, '.jsonl.tmp').filter((f) => f.startsWith(prefix)).length === 0,
  );
}

/** Waits until the log's segment is trimmed locally (uploaded, then deleted with retain 0). */
async function waitForTrimmed(dir: string, segId: string): Promise<void> {
  await waitFor(
    () => !segmentFiles(dir, '.jsonl.gz').some((f) => f.includes(`.seg-${segId}.`)),
  );
}

/** The parsed remote manifest stored under `key`. */
const manifestOf = (store: Map<string, Uint8Array>, key: string) =>
  JSON.parse(Buffer.from(store.get(key)!).toString('utf8')) as {
    v: number;
    segments: { topic: string; segmentId: string; key: string }[];
  };

const OLD_PREFIX = 'durable-log-offload';
const NEW_PREFIX = 'cold-archive-v2';
const rootKey1 = `${OLD_PREFIX}/t.seg-1-5.jsonl.gz`;
const rootManifestOld = `${OLD_PREFIX}/manifest.json`;
const rootKey2Old = `${OLD_PREFIX}/t.seg-6-10.jsonl.gz`;
const childKey1 = `${OLD_PREFIX}/t1/t1%2Forders.seg-1-5.jsonl.gz`;
const childManifestOld = `${OLD_PREFIX}/t1/manifest.json`;
const childKey2New = `${NEW_PREFIX}/t1/t1%2Forders.seg-6-10.jsonl.gz`;
const childManifestNew = `${NEW_PREFIX}/t1/manifest.json`;
const siblingKey1 = `${OLD_PREFIX}/t2/t2%2Forders.seg-1-5.jsonl.gz`;
const siblingKey2Old = `${OLD_PREFIX}/t2/t2%2Forders.seg-6-10.jsonl.gz`;
const siblingManifestOld = `${OLD_PREFIX}/t2/manifest.json`;

test('target namespace revision: new segments upload under the new prefix and the manifest moves to the new key', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, failing, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  await archive(dir, logOf(bus), 't', 1);
  assert.ok(failing.attempts.includes(childKey1));
  assert.ok(failing.attempts.includes(siblingKey1));
  assert.ok(failing.attempts.includes(rootKey1));

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey1],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t2'), {
    uploaded: 1,
    failed: 0,
    keys: [siblingKey1],
  });
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey1],
  });
  assert.ok(store.has(childKey1));
  assert.ok(store.has(childManifestOld));
  assert.ok(store.has(siblingManifestOld));
  assert.ok(store.has(rootManifestOld));

  // Stage second segments under the failing client, then revise the
  // target namespace with the good client live: the revision must
  // read the old manifest to move it (a client that cannot read it
  // fails the revision closed).
  bus.setDurableLogSegmentOffloadClient(failing, 'ops-oncall');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 6);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 6);
  await archive(dir, logOf(bus), 't', 6);
  assert.ok(failing.attempts.includes(`${OLD_PREFIX}/t1/t1%2Forders.seg-6-10.jsonl.gz`));
  assert.ok(failing.attempts.includes(`${OLD_PREFIX}/t2/t2%2Forders.seg-6-10.jsonl.gz`));
  assert.ok(failing.attempts.includes(`${OLD_PREFIX}/t.seg-6-10.jsonl.gz`));

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  bus.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', NEW_PREFIX, 'ops-oncall');
  assert.equal(childLog(bus, 't1').currentSegmentOffload()!.keyPrefix, NEW_PREFIX);
  // The root log and the sibling namespace keep their old prefix.
  assert.equal(logOf(bus).currentSegmentOffload()!.keyPrefix, OLD_PREFIX);
  assert.equal(childLog(bus, 't2').currentSegmentOffload()!.keyPrefix, OLD_PREFIX);

  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey2New],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t2'), {
    uploaded: 1,
    failed: 0,
    keys: [siblingKey2Old],
  });
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey2Old],
  });
  assert.ok(store.has(childKey2New));
  assert.ok(store.has(childManifestNew));
  assert.ok(store.has(siblingKey2Old));
  assert.ok(store.has(rootKey2Old));
  // Neither old segment was re-uploaded under the new prefix.
  assert.equal(store.has(`${NEW_PREFIX}/t1/t1%2Forders.seg-1-5.jsonl.gz`), false);
  assert.equal(store.has(`${NEW_PREFIX}/t2/t2%2Forders.seg-1-5.jsonl.gz`), false);
  assert.equal(store.has(`${NEW_PREFIX}/t.seg-1-5.jsonl.gz`), false);
  // The target child's moved manifest keeps its own namespace suffix
  // and lists both segments; the root and sibling manifests stay
  // under the old prefix and list their two segments each.
  assert.equal(manifestOf(store, childManifestNew).segments.length, 2);
  assert.equal(manifestOf(store, siblingManifestOld).segments.length, 2);
  assert.equal(manifestOf(store, rootManifestOld).segments.length, 2);
  assert.deepEqual(
    manifestOf(store, childManifestNew).segments.map((s) => s.key).sort(),
    [childKey1, childKey2New].sort(),
  );

  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    namespace: 't1',
    previous: OLD_PREFIX,
    current: NEW_PREFIX,
  });
  // A key names a remote object: it must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes(childKey1), false);
});

test('root log and sibling namespace keys are untouched, and old segments still read back at their old keys', async () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, good, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 1);
  await archive(dir, logOf(bus), 't', 1);
  await waitForTrimmed(childDir(dir, 't1'), '1-5');
  await waitForTrimmed(childDir(dir, 't2'), '1-5');
  await waitForTrimmed(dir, '1-5');
  assert.ok(store.has(childKey1));
  assert.ok(store.has(siblingKey1));
  assert.ok(store.has(rootKey1));

  bus.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', NEW_PREFIX, 'ops-oncall');
  // The moved manifest already knows the segment: nothing re-pushes
  // anywhere — the root log and the sibling are untouched too.
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t2'), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.equal(store.has(`${NEW_PREFIX}/t1/t1%2Forders.seg-1-5.jsonl.gz`), false);
  assert.ok(store.has(childKey1));
  assert.ok(store.has(siblingKey1));
  assert.ok(store.has(rootKey1));

  // The locally-trimmed target segment still replays — readback walks
  // the manifest-recorded (old) key, not a recomputed new-prefix key.
  const records = childLog(bus, 't1').readSince('t1/orders', 0, { includeArchived: true });
  assert.deepEqual(
    records.map((r) => r.payload),
    [1, 2, 3, 4, 5],
  );
  assert.ok(good.gets.includes(childKey1));
  assert.equal(good.gets.includes(`${NEW_PREFIX}/t1/t1%2Forders.seg-1-5.jsonl.gz`), false);
  assert.equal(childLog(bus, 't1').stats().s3Readbacks, 1);
});

test('the manifest moves to the new key and the old-key manifest is never updated again', async () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, good, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(dir, logOf(bus), 't', 1);
  await waitForTrimmed(childDir(dir, 't1'), '1-5');
  await waitForTrimmed(dir, '1-5');
  assert.equal(manifestOf(store, childManifestOld).segments.length, 1);
  assert.equal(manifestOf(store, rootManifestOld).segments.length, 1);
  assert.equal(good.puts.filter((k) => k === childManifestOld).length, 1);

  bus.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', NEW_PREFIX, 'ops-oncall');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 6);
  await waitForTrimmed(childDir(dir, 't1'), '6-10');

  // The new manifest lists both segments; the old-key manifest is a
  // stale snapshot of one, left in place and never written again; the
  // root manifest is untouched throughout.
  assert.equal(manifestOf(store, childManifestNew).segments.length, 2);
  assert.equal(manifestOf(store, childManifestOld).segments.length, 1);
  assert.equal(good.puts.filter((k) => k === childManifestOld).length, 1);
  assert.ok(store.has(childManifestOld));
  assert.ok(good.puts.includes(childManifestNew));
  assert.equal(manifestOf(store, rootManifestOld).segments.length, 1);
});

test('a revision identical to the current prefix is a no-op with no audit', () => {
  const bus = offloadBus(new Map<string, Uint8Array>(), new SharedStoreS3(new Map<string, Uint8Array>()));
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', OLD_PREFIX, 'ops-oncall');
  assert.equal(audit(bus).length, 0);
  assert.equal(childLog(bus, 't1').currentSegmentOffload()!.keyPrefix, OLD_PREFIX);
  assert.equal(logOf(bus).currentSegmentOffload()!.keyPrefix, OLD_PREFIX);

  bus.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', NEW_PREFIX, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  bus.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', NEW_PREFIX, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(childLog(bus, 't1').currentSegmentOffload()!.keyPrefix, NEW_PREFIX);
  assert.equal(logOf(bus).currentSegmentOffload()!.keyPrefix, OLD_PREFIX);
});

test('bus without a durable log, unknown namespace, namespace without a child log, child log without offload, and a bad actor all refuse with no audit', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', 'x'),
    /requires EventBusOptions.durableLogDir/,
  );
  const noOffload = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  noOffload.createNamespace('t1');
  assert.throws(
    () => noOffload.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', 'x'),
    /requires EventBusOptions.durableLogSegmentOffload/,
  );

  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const logged = offloadBus(store, good);
  logged.createNamespace('t1');
  assert.throws(
    () => logged.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('nope', NEW_PREFIX, 'ops'),
    /unknown namespace "nope"/,
  );
  assert.throws(
    () => logged.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('', NEW_PREFIX, 'ops'),
    /namespace prefix must be a non-empty string/,
  );
  assert.throws(
    () => logged.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', NEW_PREFIX, ''),
    RangeError,
  );
  assert.throws(
    () => logged.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', '', 'ops'),
    /keyPrefix must be a non-empty string/,
  );
  assert.throws(
    () => logged.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', 42 as unknown as string, 'ops'),
    /keyPrefix must be a non-empty string/,
  );

  // A namespace registered before the durable log was enabled has no
  // child log: its topics fall back to the root log, which the full
  // revision already covers, so the single-namespace revision refuses.
  const earlyStore = new Map<string, Uint8Array>();
  const early = new EventBus({});
  early.createNamespace('early');
  early.setDurableLog(freshDir());
  early.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 });
  early.setDurableLogSegmentOffload({ s3: new SharedStoreS3(earlyStore), keyPrefix: OLD_PREFIX }, 'ops-oncall');
  assert.throws(
    () => early.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('early', NEW_PREFIX, 'ops'),
    /was registered before the durable log was enabled and has no child log/,
  );

  // The failed calls left the live prefixes and the audit untouched.
  assert.equal(childLog(logged, 't1').currentSegmentOffload()!.keyPrefix, OLD_PREFIX);
  assert.equal(logOf(logged).currentSegmentOffload()!.keyPrefix, OLD_PREFIX);
  assert.equal(audit(logged).length, 0);
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(noOffload).length, 0);
  assert.equal(
    early.getSubscriptionAudit({ action: 'durable_log_namespace_segment_offload_key_prefix_revised' }).length,
    0,
  );

  logged.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', NEW_PREFIX, 'ops');
  assert.equal(childLog(logged, 't1').currentSegmentOffload()!.keyPrefix, NEW_PREFIX);
  assert.equal(audit(logged).length, 1);
});

test('dry-run revision only rehearses: the live prefix moves, the next pass records intended keys under it, and no manifest is ever written', async () => {
  const dir = freshDir();
  const dry = new DryRunS3Client();
  const bus = offloadBus(new Map<string, Uint8Array>(), dry, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  // The automatic pass already rehearsed once under the old prefix.
  assert.ok(
    dry.operations.some((op) => op.op === 'put' && op.key === childKey1),
  );

  bus.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', NEW_PREFIX, 'ops-oncall');
  assert.equal(childLog(bus, 't1').currentSegmentOffload()!.keyPrefix, NEW_PREFIX);
  assert.equal(logOf(bus).currentSegmentOffload()!.keyPrefix, OLD_PREFIX);

  // The next pass rehearses under the new prefix: keys are returned,
  // nothing uploads, no manifest is written, nothing is trimmed; the
  // root log still rehearses under the old prefix.
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 0,
    failed: 0,
    keys: [`${NEW_PREFIX}/t1/t1%2Forders.seg-1-5.jsonl.gz`],
  });
  assert.equal(
    dry.operations.filter((op) => op.op === 'put' && op.key === `${NEW_PREFIX}/t1/t1%2Forders.seg-1-5.jsonl.gz`)
      .length,
    1,
  );
  assert.equal(
    dry.operations.filter((op) => op.op === 'put' && op.key.endsWith('manifest.json')).length,
    0,
  );
  assert.ok(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, {
    namespace: 't1',
    previous: OLD_PREFIX,
    current: NEW_PREFIX,
  });
});
