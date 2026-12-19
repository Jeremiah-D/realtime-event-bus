/**
 * Bus-global durable-log S3 offload local-retain segment-count
 * readback (EB-669).
 *
 * `getDurableLogRetainLocalSegments()` returns the live bus-global
 * count the per-topic overrides (EB-613) fall back to — `undefined`
 * with no durable log or no offload (reading never throws, unlike
 * the setter), otherwise the live count with `Infinity` read back
 * as `Infinity`. Per-topic overrides and per-namespace revisions
 * (EB-590) never move the root reading; a global revision moves it.
 * Read-only: no audit.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import type { RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-retain-local-seg-readback-'));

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

function offloadBus(retainLocalSegments?: number): EventBus {
  return new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: {
      s3: new MemoryS3(),
      ...(retainLocalSegments === undefined ? {} : { retainLocalSegments }),
    },
  });
}

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_retain_local_segments_revised' });

test('no durable log reads undefined without throwing', () => {
  const bus = new EventBus({});
  assert.equal(bus.getDurableLogRetainLocalSegments(), undefined);
  bus.close();
});

test('durable log without offload reads undefined', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.equal(bus.getDurableLogRetainLocalSegments(), undefined);
  bus.close();
});

test('offload construction default reads back Infinity', () => {
  const bus = offloadBus();
  assert.equal(bus.getDurableLogRetainLocalSegments(), Infinity);
  bus.close();
});

test('offload construction count reads back exactly', () => {
  const bus = offloadBus(3);
  assert.equal(bus.getDurableLogRetainLocalSegments(), 3);
  bus.close();
});

test('global revisions move the root reading, including 0 and back to Infinity', () => {
  const bus = offloadBus();
  bus.setDurableLogRetainLocalSegments(2);
  assert.equal(bus.getDurableLogRetainLocalSegments(), 2);
  bus.setDurableLogRetainLocalSegments(0);
  assert.equal(bus.getDurableLogRetainLocalSegments(), 0);
  bus.setDurableLogRetainLocalSegments(Infinity);
  assert.equal(bus.getDurableLogRetainLocalSegments(), Infinity);
  bus.close();
});

test('same-value revision is a no-op: reading unchanged, no audit', () => {
  const bus = offloadBus(2);
  bus.setDurableLogRetainLocalSegments(2);
  assert.equal(bus.getDurableLogRetainLocalSegments(), 2);
  assert.deepEqual(audit(bus), []);
  bus.close();
});

test('illegal revision throws and leaves the reading unchanged', () => {
  const bus = offloadBus(2);
  for (const bad of [-1, 1.5, Number.NaN]) {
    assert.throws(() => bus.setDurableLogRetainLocalSegments(bad), RangeError);
    assert.equal(bus.getDurableLogRetainLocalSegments(), 2);
  }
  assert.deepEqual(audit(bus), []);
  bus.close();
});

test('per-topic override does not move the root reading', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogRetainLocalSegments('hot', 1);
  assert.equal(bus.getTopicDurableLogRetainLocalSegments('hot'), 1);
  assert.equal(bus.getDurableLogRetainLocalSegments(), Infinity);
  bus.close();
});

test('per-namespace revision does not move the root reading', () => {
  const bus = offloadBus();
  bus.createNamespace('t1');
  bus.reviseNamespaceDurableLogRetainLocalSegments('t1', 1);
  assert.equal(bus.getNamespaceDurableLogRetainLocalSegments('t1'), 1);
  assert.equal(bus.getDurableLogRetainLocalSegments(), Infinity);
  bus.close();
});

test('reading writes no audit entry', () => {
  const bus = offloadBus(2);
  assert.equal(bus.getDurableLogRetainLocalSegments(), 2);
  assert.equal(bus.getDurableLogRetainLocalSegments(), 2);
  assert.deepEqual(audit(bus), []);
  bus.close();
});
