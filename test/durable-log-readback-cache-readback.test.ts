/**
 * Bus-global durable-log S3 readback-cache bounds readback (EB-664).
 *
 * `getDurableLogReadbackCache()` returns the live bus-global bounds
 * the per-topic overrides (EB-617) fall back to — `undefined` with
 * no durable log or no offload, otherwise a fresh copy. Per-topic
 * overrides never move the root reading; a global revision moves it
 * while pinned topics keep their own bounds. Read-only: no audit.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import type { RemoteSegmentS3Client } from '../src/storage-s3.ts';

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-readback-cache-readback-'));

const DEFAULT_SEGMENTS = 16;
const DEFAULT_BYTES = 64 * 1024 * 1024;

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

function offloadBus(extra: { readbackCacheMaxSegments?: number; readbackCacheMaxBytes?: number } = {}): EventBus {
  return new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
    durableLogSegmentOffload: { s3: new MemoryS3(), retainLocalSegments: 0, ...extra },
  });
}

const audit = (bus: EventBus) =>
  bus.getSubscriptionAudit({ action: 'durable_log_readback_cache_revised' });

test('no durable log reads undefined', () => {
  const bus = new EventBus({});
  assert.equal(bus.getDurableLogReadbackCache(), undefined);
  bus.close();
});

test('durable log without offload reads undefined', () => {
  const bus = new EventBus({
    durableLogDir: freshDir(),
    durableLogSegmentRotation: { maxEntriesPerSegment: 5 },
  });
  assert.equal(bus.getDurableLogReadbackCache(), undefined);
  bus.close();
});

test('construction defaults read back exactly', () => {
  const bus = offloadBus();
  assert.deepEqual(bus.getDurableLogReadbackCache(), {
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  bus.close();
});

test('construction bounds read back exactly', () => {
  const bus = offloadBus({ readbackCacheMaxSegments: 4, readbackCacheMaxBytes: 1024 });
  assert.deepEqual(bus.getDurableLogReadbackCache(), {
    readbackCacheMaxSegments: 4,
    readbackCacheMaxBytes: 1024,
  });
  bus.close();
});

test('partial patch moves one bound and leaves the other', () => {
  const bus = offloadBus();
  bus.setDurableLogReadbackCache({ readbackCacheMaxSegments: 2 });
  assert.deepEqual(bus.getDurableLogReadbackCache(), {
    readbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  bus.setDurableLogReadbackCache({ readbackCacheMaxBytes: 2048 });
  assert.deepEqual(bus.getDurableLogReadbackCache(), {
    readbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: 2048,
  });
  bus.close();
});

test('returned copy is mutation-isolated and reading writes no audit', () => {
  const bus = offloadBus();
  const read = bus.getDurableLogReadbackCache()!;
  read.readbackCacheMaxSegments = 1;
  read.readbackCacheMaxBytes = 1;
  assert.deepEqual(bus.getDurableLogReadbackCache(), {
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  assert.deepEqual(audit(bus), []);
  bus.close();
});

test('per-topic override does not move the root reading', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogReadbackCache('hot', {
    readbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: 512,
  });
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('hot'), {
    readbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: 512,
  });
  assert.deepEqual(bus.getDurableLogReadbackCache(), {
    readbackCacheMaxSegments: DEFAULT_SEGMENTS,
    readbackCacheMaxBytes: DEFAULT_BYTES,
  });
  bus.close();
});

test('global revision moves the root reading while a pinned topic keeps its bounds', () => {
  const bus = offloadBus();
  bus.setTopicDurableLogReadbackCache('hot', {
    readbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: 512,
  });
  bus.setDurableLogReadbackCache({ readbackCacheMaxSegments: 8, readbackCacheMaxBytes: 4096 });
  assert.deepEqual(bus.getDurableLogReadbackCache(), {
    readbackCacheMaxSegments: 8,
    readbackCacheMaxBytes: 4096,
  });
  assert.deepEqual(bus.getTopicDurableLogReadbackCache('hot'), {
    readbackCacheMaxSegments: 2,
    readbackCacheMaxBytes: 512,
  });
  // Clearing the override falls back to the new live global bounds.
  bus.setTopicDurableLogReadbackCache('hot', undefined);
  assert.equal(bus.getTopicDurableLogReadbackCache('hot'), undefined);
  assert.deepEqual(bus.getDurableLogReadbackCache(), {
    readbackCacheMaxSegments: 8,
    readbackCacheMaxBytes: 4096,
  });
  bus.close();
});
