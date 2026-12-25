/**
 * Doctor `publish-rate-limited` check (EB-690): the
 * per-publisher publish rate limit (`setPublisherRateLimit`)
 * and the per-(topic, key) publish rate limit
 * (`setKeyRateLimit`, EB-234) shed publishes at admission when
 * their token buckets are exhausted, counted in the cumulative
 * `getStats().publisherRateLimited` / `.keyRateLimited`. The
 * bus-wide lane is graded separately (EB-689), but no check
 * graded these two, so a single noisy publisher or hot key
 * limited below its offered load kept shedding publishes that
 * will never deliver while `exportBusHealth()` reported
 * healthy. Cumulative warn family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689):
 * either total above zero warns, never auto-clears, no
 * threshold, never fails, and the detail says which lane(s)
 * shed. Read-only: the limiters and admission semantics are
 * unchanged, and publisher identities, key names, topic names,
 * and payloads never enter the report.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

/** Yields until the bus's scheduled microtask flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

function check(report: { checks: Array<{ name: string }> }, name: string) {
  const found = report.checks.find((c) => c.name === name);
  assert.ok(found, `expected a "${name}" check`);
  return found as { name: string; status: string; detail: string; suggestion: string };
}

/** Minimal valid DoctorInput for direct fault injection into diagnoseBusHealth. */
function baseInput(overrides: Partial<DoctorInput> = {}): DoctorInput {
  return {
    at: 1_000,
    aliases: [],
    slowestSubscribers: [],
    lagWatermarks: [],
    breachingSubscribers: [],
    lagThresholdMs: new Map(),
    dlqBacklog: [],
    groupLag: [],
    groupLagThresholdFor: () => 100,
    consumerGroups: [],
    namespaces: undefined,
    durableLog: undefined,
    ...overrides,
  };
}

test('an old snapshot without the field passes (absent means pre-EB-690)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'publish-rate-limited');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no per-publisher/per-key rate-limited publishes: no counters in this snapshot (it predates EB-690; live stats always carry them, zero when no per-publisher or per-key publish rate limit ever shed)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero shed in both lanes passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ publishRateLimited: { publisherTotal: 0, keyTotal: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'publish-rate-limited');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no per-publisher/per-key rate-limited publishes: 0 publish(es) shed by a per-publisher or per-key publish rate limit since start (per-publisher 0, per-key 0)',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative shed in both lanes warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ publishRateLimited: { publisherTotal: 3, keyTotal: 2 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'publish-rate-limited');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'per-publisher/per-key rate-limited publishes since start: 5 publish(es) shed at admission (per-publisher 3, per-key 2) because a per-publisher or per-key publish rate limit token bucket was exhausted — those publishes were never admitted and will not deliver, and the counters do not auto-clear when the buckets refill',
  );
  assert.equal(
    result.suggestion,
    'check whether the per-publisher and per-key publish rate limits still match offered load and raise them via setPublisherRateLimit/setKeyRateLimit if the shed is unintended (or shed load upstream); the counters are cumulative and do not auto-clear — and compare getStats().publisherRateLimited and getStats().keyRateLimited',
  );
  for (const c of report.checks) {
    if (c.name !== 'publish-rate-limited') assert.equal(c.status, 'pass', c.name);
  }
});

test('either lane alone already warns and the detail names that lane', () => {
  const publisherOnly = diagnoseBusHealth(
    baseInput({ publishRateLimited: { publisherTotal: 1, keyTotal: 0 } }),
  );
  assert.equal(publisherOnly.status, 'degraded');
  const publisherResult = check(publisherOnly, 'publish-rate-limited');
  assert.equal(publisherResult.status, 'warn');
  assert.match(publisherResult.detail, /\(per-publisher 1, per-key 0\)/);

  const keyOnly = diagnoseBusHealth(
    baseInput({ publishRateLimited: { publisherTotal: 0, keyTotal: 1 } }),
  );
  assert.equal(keyOnly.status, 'degraded');
  const keyResult = check(keyOnly, 'publish-rate-limited');
  assert.equal(keyResult.status, 'warn');
  assert.match(keyResult.detail, /\(per-publisher 0, per-key 1\)/);
});

test('huge counts still only warn (no threshold, never fail)', () => {
  const huge = diagnoseBusHealth(
    baseInput({ publishRateLimited: { publisherTotal: 1_000_000, keyTotal: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'publish-rate-limited').status, 'warn');
});

test('coexists with global-rate-limited without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      publishRateLimited: { publisherTotal: 2, keyTotal: 0 },
      globalRateLimited: { total: 4, configured: true },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'publish-rate-limited').status, 'warn');
  assert.equal(check(report, 'global-rate-limited').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      publishRateLimited: { publisherTotal: 0, keyTotal: 0 },
      globalRateLimited: { total: 0, configured: false },
    }),
  );
  assert.equal(check(clean, 'publish-rate-limited').status, 'pass');
  assert.equal(check(clean, 'global-rate-limited').status, 'pass');
});

test('the check sits after global-rate-limited in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 58);
  assert.equal(names.indexOf('publish-rate-limited'), names.indexOf('global-rate-limited') + 1);
  assert.equal(names.indexOf('outbox-relay-lag'), names.indexOf('publish-rate-limited') + 15);
});

test('bus integration: real per-publisher and per-key sheds warn, match getStats, counts only, and do not auto-clear', async () => {
  let nowMs = 0;
  const bus = new EventBus({ now: () => nowMs });
  try {
    bus.setPublisherRateLimit('hunter2-publisher', { messagesPerSec: 1, burst: 1 });
    bus.setKeyRateLimit('hunter2-topic', { messagesPerSec: 1, burst: 1 });
    const received: unknown[] = [];
    bus.subscribe('hunter2-topic', (msg) => received.push(msg.payload));
    const before = check(bus.exportBusHealth(), 'publish-rate-limited');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /\(per-publisher 0, per-key 0\)$/);

    // Per-publisher lane: first admitted, second shed at admission.
    assert.equal(
      bus.publish('hunter2-topic', 'a', { publisherId: 'hunter2-publisher' }),
      1,
    );
    assert.equal(
      bus.publish('hunter2-topic', 'hunter2-payload', {
        publisherId: 'hunter2-publisher',
      }),
      0,
    );
    // Per-key lane: a different key flows on its own bucket, the
    // hot key sheds. (Keyed publishes here carry no publisherId,
    // so the per-publisher bucket is not consulted again.)
    assert.equal(bus.publish('hunter2-topic', 'b', { key: 'hunter2-key' }), 1);
    assert.equal(bus.publish('hunter2-topic', 'hunter2-payload', { key: 'hunter2-key' }), 0);
    await flush();
    assert.deepEqual(received, ['a', 'b']);
    assert.equal(bus.getStats().publisherRateLimited, 1);
    assert.equal(bus.getStats().keyRateLimited, 1);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'publish-rate-limited');
    assert.equal(result.status, 'warn');
    assert.match(
      result.detail,
      /^per-publisher\/per-key rate-limited publishes since start: 2 publish\(es\) shed at admission \(per-publisher 1, per-key 1\) /,
    );
    for (const leaked of [
      'hunter2-publisher',
      'hunter2-key',
      'hunter2-topic',
      'hunter2-payload',
    ]) {
      assert.ok(!result.detail.includes(leaked), leaked);
      assert.ok(!result.suggestion.includes(leaked), leaked);
    }
    assert.match(result.suggestion, /setPublisherRateLimit\/setKeyRateLimit/);
    assert.match(
      result.suggestion,
      /getStats\(\)\.publisherRateLimited and getStats\(\)\.keyRateLimited$/,
    );

    // The buckets refill and publishes flow again, but the
    // cumulative counters do not clear: the warning stays.
    nowMs += 1000;
    assert.equal(
      bus.publish('hunter2-topic', 'c', { publisherId: 'hunter2-publisher' }),
      1,
    );
    await flush();
    assert.deepEqual(received, ['a', 'b', 'c']);
    assert.equal(bus.getStats().publisherRateLimited, 1);
    assert.equal(bus.getStats().keyRateLimited, 1);
    const after = check(bus.exportBusHealth(), 'publish-rate-limited');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /\(per-publisher 1, per-key 1\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: no rules configured passes as zero shed', async () => {
  const bus = new EventBus();
  try {
    const received: number[] = [];
    bus.subscribe('t', (msg) => received.push(msg.payload));
    for (let i = 0; i < 10; i++) assert.equal(bus.publish('t', i), 1);
    await flush();
    assert.deepEqual(received, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    assert.equal(bus.getStats().publisherRateLimited, 0);
    assert.equal(bus.getStats().keyRateLimited, 0);
    const result = check(bus.exportBusHealth(), 'publish-rate-limited');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no per-publisher/per-key rate-limited publishes: 0 publish(es) shed by a per-publisher or per-key publish rate limit since start (per-publisher 0, per-key 0)',
    );
  } finally {
    await bus.close();
  }
});
