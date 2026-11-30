/**
 * Durable-log S3 offload live disable (EB-585).
 *
 * `disableDurableLogSegmentOffload(actor?)` stops the upload channel
 * on the root log and every namespace child log with offload
 * installed, without restarting the bus — so a compromised bucket,
 * runaway storage cost, or an expired credential can be contained
 * while every segment keeps serving locally. Only the upload side
 * stops: segments already uploaded are not deleted and stay readable
 * (a locally-trimmed segment uploaded before the disable still
 * replays from its manifest-recorded remote key), local segments are
 * kept per the installed `retainLocalSegments`, and the remote
 * manifest is left exactly as it was. The disable clears the
 * install-once gate, so `setDurableLogSegmentOffload` accepts a fresh
 * install afterwards; a repeat disable is a silent no-op with no
 * audit; a bus whose offload was never enabled refuses with
 * `RangeError`; and the disable is audited as
 * `durable_log_segment_offload_disabled` (`{ namespaces }` — only the
 * child-log prefixes, never a key).
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { DryRunS3Client, type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-offload-disable-'));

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
  bus.getSubscriptionAudit({ action: 'durable_log_segment_offload_disabled' });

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

const PREFIX = 'durable-log-offload';
const rootKey1 = `${PREFIX}/t.seg-1-5.jsonl.gz`;
const rootKey2 = `${PREFIX}/t.seg-6-10.jsonl.gz`;
const rootManifest = `${PREFIX}/manifest.json`;

test('disable: segments sealed after the disable upload nothing and stay local', async () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, good, dir);
  await archive(dir, logOf(bus), 't', 1);
  await waitForTrimmed(dir, '1-5');
  assert.ok(store.has(rootKey1));
  assert.equal(manifestOf(store, rootManifest).segments.length, 1);

  bus.disableDurableLogSegmentOffload('ops-oncall');
  assert.equal(logOf(bus).currentSegmentOffload(), undefined);

  await archive(dir, logOf(bus), 't', 6);
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  // No new upload: the second segment never reached the remote.
  assert.equal(store.has(rootKey2), false);
  assert.equal(good.puts.filter((k) => k === rootKey2).length, 0);
  // ...and it stays local: the disable itself trims nothing, and the
  // stopped pass cannot trim it either.
  assert.ok(segmentFiles(dir, '.jsonl.gz').some((f) => f.includes('.seg-6-10.')));
  // The manifest is left exactly as it was — one segment, never
  // written again by the disable.
  assert.equal(manifestOf(store, rootManifest).segments.length, 1);
  assert.equal(good.puts.filter((k) => k === rootManifest).length, 1);

  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, { namespaces: [] });
  // A key names a remote object: it must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes(rootKey1), false);
});

test('disable fans out to child logs, and sibling namespaces are untouched', async () => {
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
  // Stage under the failing client (along the EB-582 idiom): the
  // background pass attempts the uploads but nothing lands, so the
  // explicit triggers below are the ones that upload.
  assert.ok(failing.attempts.includes(`${PREFIX}/t1/t1%2Forders.seg-1-5.jsonl.gz`));
  assert.ok(failing.attempts.includes(`${PREFIX}/t2/t2%2Forders.seg-1-5.jsonl.gz`));
  assert.ok(failing.attempts.includes(rootKey1));

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 1,
    failed: 0,
    keys: [`${PREFIX}/t1/t1%2Forders.seg-1-5.jsonl.gz`],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t2'), {
    uploaded: 1,
    failed: 0,
    keys: [`${PREFIX}/t2/t2%2Forders.seg-1-5.jsonl.gz`],
  });
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey1],
  });
  const keysBefore = [...store.keys()].sort();

  bus.disableDurableLogSegmentOffload('ops-oncall');
  assert.equal(childLog(bus, 't1').currentSegmentOffload(), undefined);
  assert.equal(childLog(bus, 't2').currentSegmentOffload(), undefined);

  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 6);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 6);
  await archive(dir, logOf(bus), 't', 6);
  assert.deepEqual(bus.triggerAllNamespacesDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [],
    namespaces: [
      { namespace: 't1', uploaded: 0, failed: 0 },
      { namespace: 't2', uploaded: 0, failed: 0 },
    ],
  });
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  // Neither namespace gained a remote object nor lost one: the
  // disable uploads nothing and deletes nothing, on any log.
  assert.deepEqual([...store.keys()].sort(), keysBefore);
  // ...and each new segment stays local in its own log's directory.
  assert.ok(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').some((f) => f.includes('.seg-6-10.')));
  assert.ok(segmentFiles(childDir(dir, 't2'), '.jsonl.gz').some((f) => f.includes('.seg-6-10.')));
  assert.ok(segmentFiles(dir, '.jsonl.gz').some((f) => f.includes('.seg-6-10.')));

  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { namespaces: ['t1', 't2'] });
});

test('already-uploaded segments still read back after the disable', async () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, good, dir);
  await archive(dir, logOf(bus), 't', 1);
  await waitForTrimmed(dir, '1-5');
  assert.ok(store.has(rootKey1));
  assert.ok(!segmentFiles(dir, '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));

  bus.disableDurableLogSegmentOffload('ops-oncall');

  // The locally-trimmed segment still replays — readback walks the
  // preserved install config, not the cleared live one.
  const records = logOf(bus).readSince('t', 0, { includeArchived: true });
  assert.deepEqual(
    records.map((r) => r.payload),
    [1, 2, 3, 4, 5],
  );
  assert.ok(good.gets.includes(rootKey1));
  assert.equal(logOf(bus).stats().s3Readbacks, 1);
});

test('disable then re-enable: the new install uploads new segments, old ones are not re-pushed', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, failing, dir);
  await archive(dir, logOf(bus), 't', 1);
  // Stage under the failing client (along the EB-582 idiom): the
  // background pass attempts the upload but nothing lands, so the
  // explicit trigger below is the one that uploads.
  assert.ok(failing.attempts.includes(rootKey1));
  assert.equal(store.has(rootKey1), false);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey1],
  });
  assert.equal(good.puts.filter((k) => k === rootKey1).length, 1);

  bus.disableDurableLogSegmentOffload('ops-oncall');
  assert.equal(logOf(bus).currentSegmentOffload(), undefined);

  // The disable cleared the install-once gate: the same options
  // install again instead of refusing "already enabled".
  bus.setDurableLogSegmentOffload({ s3: good, retainLocalSegments: 0 }, 'ops-oncall');
  assert.notEqual(logOf(bus).currentSegmentOffload(), undefined);

  // Stage the second segment under the failing client, then trigger
  // with the good client live — the same staging idiom as above.
  bus.setDurableLogSegmentOffloadClient(failing, 'ops-oncall');
  await archive(dir, logOf(bus), 't', 6);
  assert.ok(failing.attempts.includes(rootKey2));
  assert.equal(store.has(rootKey2), false);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey2],
  });
  assert.ok(store.has(rootKey2));
  // The old segment is already in the manifest: it is not re-pushed.
  assert.equal(good.puts.filter((k) => k === rootKey1).length, 1);
  assert.equal(manifestOf(store, rootManifest).segments.length, 2);

  assert.equal(audit(bus).length, 1);
  assert.equal(
    bus.getSubscriptionAudit({ action: 'durable_log_segment_offload_enabled' }).length,
    1,
  );
});

test('refusals: never-enabled, no durable log, bad actor, and closed bus — none audited', async () => {
  // A bus with a durable log but no offload has nothing to stop.
  const plainDir = freshDir();
  const plain = new EventBus({
    durableLogDir: plainDir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.throws(
    () => plain.disableDurableLogSegmentOffload('ops-oncall'),
    /requires segmentOffload to be enabled/,
  );
  assert.equal(audit(plain).length, 0);

  // A bus with no durable log at all refuses fail-closed.
  const noLog = new EventBus({});
  assert.throws(
    () => noLog.disableDurableLogSegmentOffload('ops-oncall'),
    /requires EventBusOptions\.durableLogDir to be set/,
  );
  assert.equal(audit(noLog).length, 0);

  // A bad actor refuses before anything moves.
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const bus = offloadBus(store, good);
  assert.throws(() => bus.disableDurableLogSegmentOffload(''), RangeError);
  assert.equal(audit(bus).length, 0);
  // ...and the live offload is untouched by the refused call.
  assert.notEqual(logOf(bus).currentSegmentOffload(), undefined);

  // A closed bus refuses: close() already flushed once.
  const closing = offloadBus(new Map(), new SharedStoreS3(new Map()));
  await closing.close();
  assert.throws(
    () => closing.disableDurableLogSegmentOffload('ops-oncall'),
    /bus is closed/,
  );
  assert.equal(audit(closing).length, 0);
});

test('repeat disable is a silent no-op with no audit', async () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, good, dir);
  await archive(dir, logOf(bus), 't', 1);
  await waitForTrimmed(dir, '1-5');

  bus.disableDurableLogSegmentOffload('ops-oncall');
  assert.equal(audit(bus).length, 1);

  // Disabling an already-disabled bus changes nothing — no throw,
  // no second audit entry, and the pass stays stopped.
  bus.disableDurableLogSegmentOffload('ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(logOf(bus).currentSegmentOffload(), undefined);
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
});

test('dry-run client: disable then re-enable only rehearses', async () => {
  const dry = new DryRunS3Client();
  const dir = freshDir();
  const bus = new EventBus({
    durableLogDir: dir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3: dry, retainLocalSegments: 0 },
  });
  await archive(dir, logOf(bus), 't', 1);
  // The explicit trigger is the one that rehearses: the background
  // pass already recorded the same key at seal time, and a dry-run
  // manifest always reads absent, so counts are baselined, not absolute.
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [rootKey1],
  });

  bus.disableDurableLogSegmentOffload('ops-oncall');
  assert.equal(bus.getDurableLogSegmentOffloadClientIsDryRun(), undefined);
  const putsBefore = dry.operations.filter((o) => o.op === 'put').length;
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  // The stopped pass records nothing new.
  assert.equal(dry.operations.filter((o) => o.op === 'put').length, putsBefore);

  // Re-enable with the dry-run client: the next pass rehearses again
  // — keys recorded, nothing uploaded.
  bus.setDurableLogSegmentOffload({ s3: dry, retainLocalSegments: 0 }, 'ops-oncall');
  assert.equal(bus.getDurableLogSegmentOffloadClientIsDryRun(), true);
  await archive(dir, logOf(bus), 't', 6);
  const pass = bus.triggerDurableLogOffload();
  assert.equal(pass.uploaded, 0);
  assert.equal(pass.failed, 0);
  // A dry-run manifest always reads absent, so both sealed segments
  // are rehearsed again — the rehearsal records both keys.
  assert.ok(pass.keys.includes(rootKey1));
  assert.ok(pass.keys.includes(rootKey2));
  assert.ok(dry.operations.some((o) => o.op === 'put' && o.key === rootKey2));

  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { namespaces: [] });
});
