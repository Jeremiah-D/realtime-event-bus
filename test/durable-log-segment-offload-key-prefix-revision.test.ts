/**
 * Durable-log S3 offload key-prefix live revision (EB-582).
 *
 * `reviseDurableLogSegmentOffloadKeyPrefix(keyPrefix, actor?)` moves
 * the remote key space sealed segments upload under from the old
 * prefix to the new one — so a cold-storage namespace can be
 * reorganised, or a bucket's prefix governance applied, without
 * restarting the bus. Only the prefix moves: the S3 client,
 * namespace, `retainLocalSegments`, readback-cache bounds, and
 * segment rotation are untouched, and segments already uploaded are
 * not re-pushed — the manifest moves with the revision (read from
 * the old key, written to the new key before the live prefix
 * switches), so the next pass finds the old segments already listed.
 * The uploaded segment objects stay at their old keys — not
 * re-uploaded, not deleted — and their manifest entries keep the old
 * full keys, so readback walks the manifest-recorded key and a
 * locally-trimmed segment uploaded before the revision still replays
 * from its old key, while segments sealed after the revision upload
 * under the new prefix. The old manifest key is left in place as a
 * stale snapshot, never updated again. The revision fans out to
 * every namespace child log with offload installed (each keeping its
 * own namespace suffix under the new prefix), is a no-op with no
 * audit when the prefix is unchanged, refuses fail-closed with no
 * offload or an illegal prefix, and is audited as
 * `durable_log_segment_offload_key_prefix_revised` (`{ previous,
 * current, namespaces }` — only the two prefixes, never a key).
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { DryRunS3Client, type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-offload-key-prefix-'));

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
  bus.getSubscriptionAudit({ action: 'durable_log_segment_offload_key_prefix_revised' });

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
const rootKey2New = `${NEW_PREFIX}/t.seg-6-10.jsonl.gz`;
const rootManifestNew = `${NEW_PREFIX}/manifest.json`;
const childKey1 = `${OLD_PREFIX}/t1/t1%2Forders.seg-1-5.jsonl.gz`;
const childManifestOld = `${OLD_PREFIX}/t1/manifest.json`;
const childKey2New = `${NEW_PREFIX}/t1/t1%2Forders.seg-6-10.jsonl.gz`;
const childManifestNew = `${NEW_PREFIX}/t1/manifest.json`;

test('root log revision: segments sealed after the revision upload under the new prefix, and the manifest moves to the new key', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, failing, dir);
  await archive(dir, logOf(bus), 't', 1);
  assert.ok(failing.attempts.includes(rootKey1));
  assert.equal(store.has(rootKey1), false);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey1],
  });
  assert.ok(store.has(rootKey1));
  assert.ok(store.has(rootManifestOld));

  // Stage a second segment under the failing client, then revise with
  // the good client live: the revision must read the old manifest to
  // move it (a client that cannot read it fails the revision closed).
  bus.setDurableLogSegmentOffloadClient(failing, 'ops-oncall');
  await archive(dir, logOf(bus), 't', 6);
  assert.ok(failing.attempts.includes(`${OLD_PREFIX}/t.seg-6-10.jsonl.gz`));

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  bus.reviseDurableLogSegmentOffloadKeyPrefix(NEW_PREFIX, 'ops-oncall');
  assert.equal(logOf(bus).currentSegmentOffload()!.keyPrefix, NEW_PREFIX);

  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey2New],
  });
  assert.ok(store.has(rootKey2New));
  assert.ok(store.has(rootManifestNew));
  // The old segment object stays at its old key — not re-uploaded
  // under the new prefix, not deleted.
  assert.ok(store.has(rootKey1));
  assert.equal(store.has(`${NEW_PREFIX}/t.seg-1-5.jsonl.gz`), false);
  // The moved manifest lists both segments: the old one still under
  // its old full key, the new one under the new prefix.
  const moved = manifestOf(store, rootManifestNew);
  assert.equal(moved.segments.length, 2);
  assert.deepEqual(
    moved.segments.map((s) => s.key).sort(),
    [rootKey1, rootKey2New].sort(),
  );

  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, {
    previous: OLD_PREFIX,
    current: NEW_PREFIX,
    namespaces: [],
  });
  // A key names a remote object: it must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes(rootKey1), false);
});

test('old segments are not re-uploaded after the revision, and readback still hits them at their old keys', async () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, good, dir);
  await archive(dir, logOf(bus), 't', 1);
  await waitForTrimmed(dir, '1-5');
  assert.ok(store.has(rootKey1));
  assert.ok(!segmentFiles(dir, '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));

  bus.reviseDurableLogSegmentOffloadKeyPrefix(NEW_PREFIX, 'ops-oncall');
  // The moved manifest already knows the segment: nothing re-pushes.
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.equal(store.has(`${NEW_PREFIX}/t.seg-1-5.jsonl.gz`), false);
  assert.ok(store.has(rootKey1));

  // The locally-trimmed segment still replays — readback walks the
  // manifest-recorded (old) key, not a recomputed new-prefix key.
  const records = logOf(bus).readSince('t', 0, { includeArchived: true });
  assert.deepEqual(
    records.map((r) => r.payload),
    [1, 2, 3, 4, 5],
  );
  assert.ok(good.gets.includes(rootKey1));
  assert.equal(good.gets.includes(`${NEW_PREFIX}/t.seg-1-5.jsonl.gz`), false);
  assert.equal(logOf(bus).stats().s3Readbacks, 1);
});

test('the manifest moves to the new key and the old-key manifest is never updated again', async () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, good, dir);
  await archive(dir, logOf(bus), 't', 1);
  await waitForTrimmed(dir, '1-5');
  assert.equal(manifestOf(store, rootManifestOld).segments.length, 1);
  assert.equal(good.puts.filter((k) => k === rootManifestOld).length, 1);

  bus.reviseDurableLogSegmentOffloadKeyPrefix(NEW_PREFIX, 'ops-oncall');
  await archive(dir, logOf(bus), 't', 6);
  await waitForTrimmed(dir, '6-10');

  // The new manifest lists both segments; the old-key manifest is a
  // stale snapshot of one, left in place and never written again.
  assert.equal(manifestOf(store, rootManifestNew).segments.length, 2);
  assert.equal(manifestOf(store, rootManifestOld).segments.length, 1);
  assert.equal(good.puts.filter((k) => k === rootManifestOld).length, 1);
  assert.ok(store.has(rootManifestOld));
  assert.ok(good.puts.includes(rootManifestNew));
});

test('child log revision: child segment keys carry the new prefix plus their own suffix, and the root log keys are untouched', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, failing, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(dir, logOf(bus), 't', 1);
  assert.ok(failing.attempts.includes(childKey1));
  assert.ok(failing.attempts.includes(rootKey1));

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey1],
  });
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey1],
  });

  // Stage second segments under the failing client, then revise with
  // the good client live: the revision must read each old manifest
  // to move it (a client that cannot read it fails the revision
  // closed).
  bus.setDurableLogSegmentOffloadClient(failing, 'ops-oncall');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 6);
  await archive(dir, logOf(bus), 't', 6);
  assert.ok(failing.attempts.includes(`${OLD_PREFIX}/t1/t1%2Forders.seg-6-10.jsonl.gz`));
  assert.ok(failing.attempts.includes(`${OLD_PREFIX}/t.seg-6-10.jsonl.gz`));

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  bus.reviseDurableLogSegmentOffloadKeyPrefix(NEW_PREFIX, 'ops-oncall');
  assert.equal(childLog(bus, 't1').currentSegmentOffload()!.keyPrefix, NEW_PREFIX);
  assert.equal(logOf(bus).currentSegmentOffload()!.keyPrefix, NEW_PREFIX);

  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey2New],
  });
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey2New],
  });
  assert.ok(store.has(childKey2New));
  assert.ok(store.has(childManifestNew));
  assert.ok(store.has(rootKey2New));
  assert.ok(store.has(rootManifestNew));
  // Neither old segment was re-uploaded under the new prefix.
  assert.equal(store.has(`${NEW_PREFIX}/t1/t1%2Forders.seg-1-5.jsonl.gz`), false);
  assert.equal(store.has(`${NEW_PREFIX}/t.seg-1-5.jsonl.gz`), false);
  // The child's moved manifest keeps its own namespace suffix.
  assert.equal(manifestOf(store, childManifestNew).segments.length, 2);
  assert.equal(manifestOf(store, rootManifestNew).segments.length, 2);

  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, {
    previous: OLD_PREFIX,
    current: NEW_PREFIX,
    namespaces: ['t1', 't2'],
  });
});

test('a revision identical to the current prefix is a no-op with no audit', () => {
  const bus = offloadBus(new Map<string, Uint8Array>(), new SharedStoreS3(new Map<string, Uint8Array>()));
  bus.reviseDurableLogSegmentOffloadKeyPrefix(OLD_PREFIX, 'ops-oncall');
  assert.equal(audit(bus).length, 0);
  assert.equal(logOf(bus).currentSegmentOffload()!.keyPrefix, OLD_PREFIX);

  bus.reviseDurableLogSegmentOffloadKeyPrefix(NEW_PREFIX, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  bus.reviseDurableLogSegmentOffloadKeyPrefix(NEW_PREFIX, 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(logOf(bus).currentSegmentOffload()!.keyPrefix, NEW_PREFIX);
});

test('bus without a durable log refuses; bus without offload refuses; an illegal prefix refuses with live untouched, and a later legal revision still succeeds', () => {
  const bus = new EventBus({});
  assert.throws(
    () => bus.reviseDurableLogSegmentOffloadKeyPrefix('x'),
    /requires EventBusOptions.durableLogDir/,
  );
  const noOffload = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.throws(
    () => noOffload.reviseDurableLogSegmentOffloadKeyPrefix('x'),
    /requires EventBusOptions.durableLogSegmentOffload/,
  );

  const logged = offloadBus(
    new Map<string, Uint8Array>(),
    new SharedStoreS3(new Map<string, Uint8Array>()),
  );
  assert.throws(
    () => logged.reviseDurableLogSegmentOffloadKeyPrefix(NEW_PREFIX, ''),
    RangeError,
  );
  assert.throws(
    () => logged.reviseDurableLogSegmentOffloadKeyPrefix('', 'ops'),
    /keyPrefix must be a non-empty string/,
  );
  assert.throws(
    () => logged.reviseDurableLogSegmentOffloadKeyPrefix(42 as unknown as string, 'ops'),
    /keyPrefix must be a non-empty string/,
  );
  // The failed calls left the live prefix and the audit untouched.
  assert.equal(logOf(logged).currentSegmentOffload()!.keyPrefix, OLD_PREFIX);
  assert.equal(audit(logged).length, 0);
  assert.equal(audit(bus).length, 0);
  assert.equal(audit(noOffload).length, 0);

  logged.reviseDurableLogSegmentOffloadKeyPrefix(NEW_PREFIX, 'ops');
  assert.equal(logOf(logged).currentSegmentOffload()!.keyPrefix, NEW_PREFIX);
  assert.equal(audit(logged).length, 1);
});

test('dry-run revision only rehearses: the live prefix moves, the next pass records intended keys under it, and no manifest is ever written', async () => {
  const dir = freshDir();
  const dry = new DryRunS3Client();
  const bus = offloadBus(new Map<string, Uint8Array>(), dry, dir);
  await archive(dir, logOf(bus), 't', 1);
  // The automatic pass already rehearsed once under the old prefix.
  assert.ok(
    dry.operations.some((op) => op.op === 'put' && op.key === rootKey1),
  );

  bus.reviseDurableLogSegmentOffloadKeyPrefix(NEW_PREFIX, 'ops-oncall');
  assert.equal(logOf(bus).currentSegmentOffload()!.keyPrefix, NEW_PREFIX);

  // The next pass rehearses under the new prefix: keys are returned,
  // nothing uploads, no manifest is written, nothing is trimmed.
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [`${NEW_PREFIX}/t.seg-1-5.jsonl.gz`],
  });
  assert.equal(
    dry.operations.filter((op) => op.op === 'put' && op.key === `${NEW_PREFIX}/t.seg-1-5.jsonl.gz`)
      .length,
    1,
  );
  assert.equal(
    dry.operations.filter((op) => op.op === 'put' && op.key.endsWith('manifest.json')).length,
    0,
  );
  assert.ok(segmentFiles(dir, '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));
  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, {
    previous: OLD_PREFIX,
    current: NEW_PREFIX,
    namespaces: [],
  });
});
