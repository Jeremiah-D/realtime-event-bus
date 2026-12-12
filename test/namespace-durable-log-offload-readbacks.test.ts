/**
 * Single-namespace durable-log S3 offload live readbacks (EB-621).
 *
 * `getNamespaceDurableLogRetainLocalSegments` /
 * `listNamespaceDurableLogRetainLocalSegments`,
 * `getNamespaceDurableLogSegmentOffloadKeyPrefix` /
 * `listNamespaceDurableLogSegmentOffloadKeyPrefixes`, and
 * `getNamespaceDurableLogSegmentOffloadEnabled` /
 * `listNamespaceDurableLogSegmentOffloadEnabled` read back what one
 * namespace's child log currently carries — the values the EB-590 /
 * EB-586 revisions installed, or the bus-global values it opened with
 * / a later global fan-out moved it to. Live readbacks, not pinned
 * overrides: a global revision moves every child log and the readback
 * follows. An unknown namespace (or one with no child log) reads
 * `undefined` instead of throwing; a child log with offload stopped
 * (EB-589) reads `enabled: false` with retain/key-prefix back to
 * `undefined`. Pure reads: no audit is written.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import type { RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-ns-offload-readbacks-'));

/** In-memory `RemoteSegmentS3Client`. */
class MemoryS3 implements RemoteSegmentS3Client {
  readonly objects = new Map<string, Uint8Array>();

  putObject(key: string, body: Uint8Array): void {
    this.objects.set(key, Uint8Array.from(body));
  }

  getObject(key: string): Uint8Array | undefined {
    const body = this.objects.get(key);
    return body === undefined ? undefined : Uint8Array.from(body);
  }

  headObject(key: string): boolean {
    return this.objects.has(key);
  }

  listObjects(prefix: string): string[] {
    return [...this.objects.keys()].filter((k) => k.startsWith(prefix)).sort();
  }

  deleteObject(key: string): void {
    this.objects.delete(key);
  }
}

/** A bus with S3 offload enabled on its durable log. */
function offloadBus(extra: { retainLocalSegments?: number; keyPrefix?: string } = {}): EventBus {
  return new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3: new MemoryS3(), ...extra },
  });
}

test('installed namespaces read back the values they opened with, in registration order', () => {
  const bus = offloadBus({ retainLocalSegments: 2, keyPrefix: 'cold' });
  bus.createNamespace('t2');
  bus.createNamespace('t1');

  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('t1'), 2);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadKeyPrefix('t1'), 'cold');
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadEnabled('t1'), true);
  assert.deepEqual(bus.listNamespaceDurableLogRetainLocalSegments(), [
    { namespace: 't2', retainLocalSegments: 2 },
    { namespace: 't1', retainLocalSegments: 2 },
  ]);
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadKeyPrefixes(), [
    { namespace: 't2', keyPrefix: 'cold' },
    { namespace: 't1', keyPrefix: 'cold' },
  ]);
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadEnabled(), [
    { namespace: 't2', enabled: true },
    { namespace: 't1', enabled: true },
  ]);
});

test('per-namespace revisions read back on that namespace alone; siblings keep theirs', () => {
  const bus = offloadBus({ retainLocalSegments: 2, keyPrefix: 'cold' });
  bus.createNamespace('t1');
  bus.createNamespace('t2');

  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 1, 'ops-oncall');
  bus.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', 'tenant-one', 'ops-oncall');

  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('t1'), 1);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadKeyPrefix('t1'), 'tenant-one');
  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('t2'), 2);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadKeyPrefix('t2'), 'cold');
  assert.deepEqual(bus.listNamespaceDurableLogRetainLocalSegments(), [
    { namespace: 't1', retainLocalSegments: 1 },
    { namespace: 't2', retainLocalSegments: 2 },
  ]);
});

test('the construction default retain count reads back as Infinity', () => {
  const bus = offloadBus();
  bus.createNamespace('t1');
  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('t1'), Infinity);
  assert.deepEqual(bus.listNamespaceDurableLogRetainLocalSegments(), [
    { namespace: 't1', retainLocalSegments: Infinity },
  ]);
  assert.equal(
    bus.getNamespaceDurableLogSegmentOffloadKeyPrefix('t1'),
    'durable-log-offload',
  );
});

test('enabled keeps three states distinct: unknown / no child log, child without offload, installed', () => {
  const bus = offloadBus({ retainLocalSegments: 2 });
  bus.createNamespace('t1');
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadEnabled('nope'), undefined);
  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('nope'), undefined);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadKeyPrefix('nope'), undefined);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadEnabled('t1'), true);

  // A namespace registered before the durable log was enabled has no
  // child log: it reads like an unknown namespace, not like a stopped
  // tenant.
  const early = new EventBus({});
  early.createNamespace('early');
  early.setDurableLog(freshDir());
  early.setDurableLogSegmentRotation({ maxEntriesPerSegment: 5 });
  early.setDurableLogSegmentOffload({ s3: new MemoryS3() }, 'ops-oncall');
  assert.equal(early.getNamespaceDurableLogSegmentOffloadEnabled('early'), undefined);
  assert.equal(early.getNamespaceDurableLogRetainLocalSegments('early'), undefined);
  assert.deepEqual(early.listNamespaceDurableLogSegmentOffloadEnabled(), []);

  // A child log on a bus with no offload installed reads false, with
  // retain/key-prefix undefined, and stays on the enabled list only.
  const plain = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  plain.createNamespace('t1');
  assert.equal(plain.getNamespaceDurableLogSegmentOffloadEnabled('t1'), false);
  assert.equal(plain.getNamespaceDurableLogRetainLocalSegments('t1'), undefined);
  assert.equal(plain.getNamespaceDurableLogSegmentOffloadKeyPrefix('t1'), undefined);
  assert.deepEqual(plain.listNamespaceDurableLogSegmentOffloadEnabled(), [
    { namespace: 't1', enabled: false },
  ]);
  assert.deepEqual(plain.listNamespaceDurableLogRetainLocalSegments(), []);
  assert.deepEqual(plain.listNamespaceDurableLogSegmentOffloadKeyPrefixes(), []);
});

test('after a namespace disable, enabled reads false and retain/key-prefix return to undefined', () => {
  const bus = offloadBus({ retainLocalSegments: 2, keyPrefix: 'cold' });
  bus.createNamespace('t1');
  bus.createNamespace('t2');
  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 1, 'ops-oncall');

  bus.disableNamespaceDurableLogSegmentOffload('t1', 'ops-oncall');

  assert.equal(bus.getNamespaceDurableLogSegmentOffloadEnabled('t1'), false);
  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('t1'), undefined);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadKeyPrefix('t1'), undefined);
  // The stopped tenant drops off the retain/key-prefix lists but stays
  // visible on the enabled list; the sibling is untouched.
  assert.deepEqual(bus.listNamespaceDurableLogRetainLocalSegments(), [
    { namespace: 't2', retainLocalSegments: 2 },
  ]);
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadKeyPrefixes(), [
    { namespace: 't2', keyPrefix: 'cold' },
  ]);
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadEnabled(), [
    { namespace: 't1', enabled: false },
    { namespace: 't2', enabled: true },
  ]);
});

test('a global revision fans out over per-namespace values and the readback follows', () => {
  const bus = offloadBus({ retainLocalSegments: 2, keyPrefix: 'cold' });
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 1, 'ops-oncall');
  bus.reviseNamespaceDurableLogSegmentOffloadKeyPrefix('t1', 'tenant-one', 'ops-oncall');
  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('t1'), 1);

  // Live readback, not a pin: the global fan-out silently moves the
  // child log, and the readback reports the new live values.
  bus.setDurableLogRetainLocalSegments(3, 'ops-lead');
  bus.reviseDurableLogSegmentOffloadKeyPrefix('cold-v2', 'ops-lead');
  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('t1'), 3);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadKeyPrefix('t1'), 'cold-v2');
});

test('readbacks on a bus with no durable log read undefined and empty, and write no audit', () => {
  const bus = new EventBus({});
  bus.createNamespace('t1');
  const auditBefore = bus.getSubscriptionAudit().length;

  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('t1'), undefined);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadKeyPrefix('t1'), undefined);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadEnabled('t1'), undefined);
  assert.deepEqual(bus.listNamespaceDurableLogRetainLocalSegments(), []);
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadKeyPrefixes(), []);
  assert.deepEqual(bus.listNamespaceDurableLogSegmentOffloadEnabled(), []);
  assert.equal(bus.getSubscriptionAudit().length, auditBefore);

  const logged = offloadBus({ retainLocalSegments: 2 });
  logged.createNamespace('t1');
  const loggedAuditBefore = logged.getSubscriptionAudit().length;
  logged.getNamespaceDurableLogRetainLocalSegments('t1');
  logged.listNamespaceDurableLogSegmentOffloadEnabled();
  assert.equal(logged.getSubscriptionAudit().length, loggedAuditBefore);
});

test('list rows are fresh objects: mutating them cannot move a live value', () => {
  const bus = offloadBus({ retainLocalSegments: 2, keyPrefix: 'cold' });
  bus.createNamespace('t1');

  const retainRows = bus.listNamespaceDurableLogRetainLocalSegments();
  retainRows[0].retainLocalSegments = 99;
  const prefixRows = bus.listNamespaceDurableLogSegmentOffloadKeyPrefixes();
  prefixRows[0].keyPrefix = 'moved';
  const enabledRows = bus.listNamespaceDurableLogSegmentOffloadEnabled();
  enabledRows[0].enabled = false;

  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('t1'), 2);
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadKeyPrefix('t1'), 'cold');
  assert.equal(bus.getNamespaceDurableLogSegmentOffloadEnabled('t1'), true);
});
