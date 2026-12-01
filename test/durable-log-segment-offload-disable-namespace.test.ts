/**
 * Durable-log S3 offload live disable for one namespace (EB-589).
 *
 * `disableNamespaceDurableLogSegmentOffload(namespace, actor?)` stops
 * the upload channel on one namespace's child log alone, without
 * restarting the bus — so one tenant's compromised bucket, runaway
 * storage cost, or expired credential can be contained while the
 * root log and every sibling namespace keep uploading. Only the
 * upload side stops, and only for that namespace: segments already
 * uploaded are not deleted and stay readable (a locally-trimmed
 * segment uploaded before the disable still replays from its
 * manifest-recorded remote key), local segments are kept per the
 * installed `retainLocalSegments`, and the remote manifest is left
 * exactly as it was. The disable clears the install-once gate of
 * that child log, so a later full re-enable fans the install back
 * out to it; a repeat disable is a silent no-op with no audit; a
 * child log without offload refuses with `RangeError`; and the
 * disable is audited as
 * `durable_log_namespace_segment_offload_disabled` (`{ namespace }`
 * — only the prefix, never a key).
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { DurableTopicLog } from '../src/durablelog.ts';
import { type RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-offload-disable-namespace-'));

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
  bus.getSubscriptionAudit({ action: 'durable_log_namespace_segment_offload_disabled' });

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
const childKey1 = (ns: string) => `${PREFIX}/${ns}/${encodeURIComponent(`${ns}/orders`)}.seg-1-5.jsonl.gz`;
const childKey2 = (ns: string) => `${PREFIX}/${ns}/${encodeURIComponent(`${ns}/orders`)}.seg-6-10.jsonl.gz`;
const childManifest = (ns: string) => `${PREFIX}/${ns}/manifest.json`;

test('disable: the target namespace stops uploading while the sibling namespace keeps uploading', async () => {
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
  assert.ok(failing.attempts.includes(childKey1('t1')));
  assert.ok(failing.attempts.includes(childKey1('t2')));
  assert.ok(failing.attempts.includes(rootKey1));

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey1('t1')],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t2'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey1('t2')],
  });
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey1],
  });

  bus.disableNamespaceDurableLogSegmentOffload('t1', 'ops-oncall');
  assert.equal(childLog(bus, 't1').currentSegmentOffload(), undefined);
  // The sibling keeps its live offload.
  assert.notEqual(childLog(bus, 't2').currentSegmentOffload(), undefined);

  // Stage the second segments under the failing client, so the
  // explicit triggers below are the ones that upload — the sibling's
  // background pass must not beat them to it.
  bus.setDurableLogSegmentOffloadClient(failing, 'ops-oncall');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 6);
  await archive(childDir(dir, 't2'), childLog(bus, 't2'), 't2/orders', 6);
  await archive(dir, logOf(bus), 't', 6);
  assert.ok(failing.attempts.includes(childKey2('t2')));
  assert.ok(failing.attempts.includes(rootKey2));
  // The disabled namespace attempts nothing: its pass is stopped.
  assert.equal(failing.attempts.includes(childKey2('t1')), false);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t2'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey2('t2')],
  });
  // No new upload for the disabled namespace, and its manifest is
  // left exactly as it was — one segment, never written again.
  assert.equal(store.has(childKey2('t1')), false);
  assert.equal(good.puts.filter((k) => k === childKey2('t1')).length, 0);
  assert.equal(manifestOf(store, childManifest('t1')).segments.length, 1);
  assert.equal(good.puts.filter((k) => k === childManifest('t1')).length, 1);
  // ...while the sibling's second segment landed and its manifest grew.
  assert.ok(store.has(childKey2('t2')));
  assert.equal(manifestOf(store, childManifest('t2')).segments.length, 2);
  // ...and the disabled namespace's new segment stays local.
  assert.ok(segmentFiles(childDir(dir, 't1'), '.jsonl.gz').some((f) => f.includes('.seg-6-10.')));

  assert.equal(audit(bus).length, 1);
  assert.equal(audit(bus)[0].actor, 'ops-oncall');
  assert.deepEqual(audit(bus)[0].detail, { namespace: 't1' });
  // A key names a remote object: it must never reach the audit trail.
  assert.equal(JSON.stringify(audit(bus)).includes(childKey1('t1')), false);
});

test('disable: the root log is untouched and keeps uploading', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, failing, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await archive(dir, logOf(bus), 't', 1);
  assert.ok(failing.attempts.includes(childKey1('t1')));
  assert.ok(failing.attempts.includes(rootKey1));

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey1('t1')],
  });
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey1],
  });

  bus.disableNamespaceDurableLogSegmentOffload('t1', 'ops-oncall');
  assert.equal(childLog(bus, 't1').currentSegmentOffload(), undefined);
  // The root log keeps its live offload.
  assert.notEqual(logOf(bus).currentSegmentOffload(), undefined);

  // Stage the root's second segment under the failing client, so the
  // explicit trigger below is the one that uploads it.
  bus.setDurableLogSegmentOffloadClient(failing, 'ops-oncall');
  await archive(dir, logOf(bus), 't', 6);
  assert.ok(failing.attempts.includes(rootKey2));

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerDurableLogOffload(), {
    uploaded: 1,
    failed: 0,
    keys: [rootKey2],
  });
  assert.ok(store.has(rootKey2));
  assert.equal(manifestOf(store, rootManifest).segments.length, 2);

  assert.equal(audit(bus).length, 1);
  assert.deepEqual(audit(bus)[0].detail, { namespace: 't1' });
});

test('already-uploaded segments of the disabled namespace still read back', async () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, good, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await waitForTrimmed(childDir(dir, 't1'), '1-5');
  assert.ok(store.has(childKey1('t1')));
  assert.ok(!segmentFiles(childDir(dir, 't1'), '.jsonl.gz').some((f) => f.includes('.seg-1-5.')));

  bus.disableNamespaceDurableLogSegmentOffload('t1', 'ops-oncall');

  // The locally-trimmed segment still replays — readback walks the
  // preserved install config, not the cleared live one.
  const records = childLog(bus, 't1').readSince('t1/orders', 0, { includeArchived: true });
  assert.deepEqual(
    records.map((r) => r.payload),
    [1, 2, 3, 4, 5],
  );
  assert.ok(good.gets.includes(childKey1('t1')));
  assert.equal(childLog(bus, 't1').stats().s3Readbacks, 1);
});

test('disable then full re-enable: the fan-out re-installs the singly-disabled child log', async () => {
  const store = new Map<string, Uint8Array>();
  const failing = new FailingS3();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, failing, dir);
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  // Stage under the failing client (along the EB-582 idiom): the
  // background pass attempts the upload but nothing lands, so the
  // explicit trigger below is the one that uploads.
  assert.ok(failing.attempts.includes(childKey1('t1')));
  assert.equal(store.has(childKey1('t1')), false);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey1('t1')],
  });
  assert.equal(good.puts.filter((k) => k === childKey1('t1')).length, 1);

  bus.disableNamespaceDurableLogSegmentOffload('t1', 'ops-oncall');
  assert.equal(childLog(bus, 't1').currentSegmentOffload(), undefined);

  // The single-namespace disable cleared the child log's install-once
  // gate: the full cycle below re-installs it instead of refusing
  // "already configured".
  bus.disableDurableLogSegmentOffload('ops-oncall');
  assert.equal(childLog(bus, 't2').currentSegmentOffload(), undefined);
  assert.equal(logOf(bus).currentSegmentOffload(), undefined);

  bus.setDurableLogSegmentOffload({ s3: good, retainLocalSegments: 0 }, 'ops-oncall');
  assert.notEqual(childLog(bus, 't1').currentSegmentOffload(), undefined);
  assert.notEqual(childLog(bus, 't2').currentSegmentOffload(), undefined);
  assert.notEqual(logOf(bus).currentSegmentOffload(), undefined);

  // Stage the second segment under the failing client, then trigger
  // with the good client live — the same staging idiom as above.
  bus.setDurableLogSegmentOffloadClient(failing, 'ops-oncall');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 6);
  assert.ok(failing.attempts.includes(childKey2('t1')));
  assert.equal(store.has(childKey2('t1')), false);

  bus.setDurableLogSegmentOffloadClient(good, 'ops-oncall');
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 1,
    failed: 0,
    keys: [childKey2('t1')],
  });
  assert.ok(store.has(childKey2('t1')));
  // The old segment is already in the manifest: it is not re-pushed.
  assert.equal(good.puts.filter((k) => k === childKey1('t1')).length, 1);
  assert.equal(manifestOf(store, childManifest('t1')).segments.length, 2);

  assert.equal(audit(bus).length, 1);
  assert.equal(
    bus.getSubscriptionAudit({ action: 'durable_log_segment_offload_disabled' }).length,
    1,
  );
  assert.equal(
    bus.getSubscriptionAudit({ action: 'durable_log_segment_offload_enabled' }).length,
    1,
  );
});

test('refusals: unknown namespace, no child log, no offload, no durable log, bad actor — none audited', async () => {
  // A bus with no durable log at all refuses fail-closed.
  const noLog = new EventBus({});
  assert.throws(
    () => noLog.disableNamespaceDurableLogSegmentOffload('t1', 'ops-oncall'),
    /requires EventBusOptions\.durableLogDir to be set/,
  );
  assert.equal(audit(noLog).length, 0);

  // A bus with a durable log but no offload has nothing to stop: the
  // refusal rides the log-level gate (`uninstallSegmentOffload`
  // throws when offload was never installed).
  const plainDir = freshDir();
  const plain = new EventBus({
    durableLogDir: plainDir,
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  plain.createNamespace('t1');
  assert.throws(
    () => plain.disableNamespaceDurableLogSegmentOffload('t1', 'ops-oncall'),
    /requires segmentOffload to be enabled/,
  );
  assert.equal(audit(plain).length, 0);

  // An unknown namespace, an illegal prefix, and a bad actor all
  // refuse before anything moves.
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const logged = offloadBus(store, good);
  logged.createNamespace('t1');
  assert.throws(
    () => logged.disableNamespaceDurableLogSegmentOffload('nope', 'ops-oncall'),
    /unknown namespace "nope"/,
  );
  assert.throws(
    () => logged.disableNamespaceDurableLogSegmentOffload('', 'ops-oncall'),
    /namespace prefix must be a non-empty string/,
  );
  assert.throws(() => logged.disableNamespaceDurableLogSegmentOffload('t1', ''), RangeError);
  assert.equal(audit(logged).length, 0);
  // ...and the live offload is untouched by the refused calls.
  assert.notEqual(childLog(logged, 't1').currentSegmentOffload(), undefined);

  // A namespace registered before the durable log was enabled has no
  // child log: its topics fall back to the root log, which the full
  // disable already covers, so the single-namespace disable refuses.
  const earlyStore = new Map<string, Uint8Array>();
  const early = new EventBus({});
  early.createNamespace('early');
  early.setDurableLog(freshDir());
  early.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 });
  early.setDurableLogSegmentOffload({ s3: new SharedStoreS3(earlyStore), keyPrefix: PREFIX }, 'ops-oncall');
  assert.throws(
    () => early.disableNamespaceDurableLogSegmentOffload('early', 'ops-oncall'),
    /was registered before the durable log was enabled and has no child log/,
  );
  assert.equal(audit(early).length, 0);
});

test('repeat disable is a silent no-op with no audit', async () => {
  const store = new Map<string, Uint8Array>();
  const good = new SharedStoreS3(store);
  const dir = freshDir();
  const bus = offloadBus(store, good, dir);
  bus.createNamespace('t1');
  await archive(childDir(dir, 't1'), childLog(bus, 't1'), 't1/orders', 1);
  await waitForTrimmed(childDir(dir, 't1'), '1-5');

  bus.disableNamespaceDurableLogSegmentOffload('t1', 'ops-oncall');
  assert.equal(audit(bus).length, 1);

  // Disabling an already-disabled namespace changes nothing — no
  // throw, no second audit entry, and the pass stays stopped.
  bus.disableNamespaceDurableLogSegmentOffload('t1', 'ops-oncall');
  assert.equal(audit(bus).length, 1);
  assert.equal(childLog(bus, 't1').currentSegmentOffload(), undefined);
  assert.deepEqual(bus.triggerNamespaceDurableLogOffload('t1'), {
    uploaded: 0,
    failed: 0,
    keys: [],
  });
});
