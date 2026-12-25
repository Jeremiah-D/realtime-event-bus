/**
 * Doctor `subscription-expiry` check (EB-691): a subscription
 * lease (`leaseMs`, EB-69) and the idle reclamation window
 * (`maxIdleMs`, EB-72) auto-unsubscribe the subscriber when
 * they elapse, counted in the cumulative
 * `getStats().expiredLeases` / `.idleExpired`. No check graded
 * either, so a subscriber that forgets to renew its lease — or
 * goes quiet past its idle window — silently stopped receiving
 * while `exportBusHealth()` reported healthy. Cumulative warn
 * family
 * (EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690):
 * either total above zero warns, never auto-clears, no
 * threshold, never fails, and the detail says which lane(s)
 * expired. Read-only: lease/idle semantics and callbacks are
 * unchanged, and subscriber identities and patterns never
 * enter the report.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

/** Yields until the bus's scheduled microtask flush has run. */
const flush = () => new Promise<void>((resolve) => setImmediate(resolve));
const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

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

test('an old snapshot without the field passes (absent means pre-EB-691)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'subscription-expiry');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no subscription lease/idle expiries: no counters in this snapshot (it predates EB-691; live stats always carry them, zero when no subscription lease or idle window ever expired)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero expiries in both lanes passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ subscriptionExpiry: { leaseTotal: 0, idleTotal: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'subscription-expiry');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no subscription lease/idle expiries: 0 subscription(s) auto-unsubscribed by lease or idle expiry since start (lease 0, idle 0)',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative expiries in both lanes warns degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({ subscriptionExpiry: { leaseTotal: 3, idleTotal: 2 } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'subscription-expiry');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'subscription lease/idle expiries since start: 5 subscription(s) auto-unsubscribed (lease 3, idle 2) because a subscription lease ran out or an idle window elapsed — those subscribers receive nothing further, and the counters do not auto-clear when a subscriber re-subscribes',
  );
  assert.equal(
    result.suggestion,
    'check whether the expired subscribers meant to disappear: renew leases via renewLease before they run out, or widen maxIdleMs / check idleActivity if a quiet-but-live subscriber was reclaimed; the counters are cumulative and do not auto-clear — and compare getStats().expiredLeases and getStats().idleExpired',
  );
  for (const c of report.checks) {
    if (c.name !== 'subscription-expiry') assert.equal(c.status, 'pass', c.name);
  }
});

test('either lane alone already warns and the detail names that lane', () => {
  const leaseOnly = diagnoseBusHealth(
    baseInput({ subscriptionExpiry: { leaseTotal: 1, idleTotal: 0 } }),
  );
  assert.equal(leaseOnly.status, 'degraded');
  const leaseResult = check(leaseOnly, 'subscription-expiry');
  assert.equal(leaseResult.status, 'warn');
  assert.match(leaseResult.detail, /\(lease 1, idle 0\)/);

  const idleOnly = diagnoseBusHealth(
    baseInput({ subscriptionExpiry: { leaseTotal: 0, idleTotal: 1 } }),
  );
  assert.equal(idleOnly.status, 'degraded');
  const idleResult = check(idleOnly, 'subscription-expiry');
  assert.equal(idleResult.status, 'warn');
  assert.match(idleResult.detail, /\(lease 0, idle 1\)/);
});

test('huge counts still only warn (no threshold, never fail)', () => {
  const huge = diagnoseBusHealth(
    baseInput({ subscriptionExpiry: { leaseTotal: 1_000_000, idleTotal: 1_000_000 } }),
  );
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'subscription-expiry').status, 'warn');
});

test('coexists with publish-rate-limited without interference', () => {
  const report = diagnoseBusHealth(
    baseInput({
      subscriptionExpiry: { leaseTotal: 2, idleTotal: 0 },
      publishRateLimited: { publisherTotal: 1, keyTotal: 0 },
    }),
  );
  assert.equal(report.status, 'degraded');
  assert.equal(check(report, 'subscription-expiry').status, 'warn');
  assert.equal(check(report, 'publish-rate-limited').status, 'warn');
  const clean = diagnoseBusHealth(
    baseInput({
      subscriptionExpiry: { leaseTotal: 0, idleTotal: 0 },
      publishRateLimited: { publisherTotal: 0, keyTotal: 0 },
    }),
  );
  assert.equal(check(clean, 'subscription-expiry').status, 'pass');
  assert.equal(check(clean, 'publish-rate-limited').status, 'pass');
});

test('the check sits after publish-rate-limited in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 60);
  assert.equal(
    names.indexOf('subscription-expiry'),
    names.indexOf('publish-rate-limited') + 1,
  );
  assert.equal(
    names.indexOf('unregistered-topic-publishes'),
    names.indexOf('subscription-expiry') + 1,
  );
});

test('bus integration: real lease and idle expiries warn, match getStats, counts only, and do not auto-clear', async () => {
  const bus = new EventBus();
  try {
    const received: unknown[] = [];
    bus.subscribe('hunter2-lease-topic', (msg) => received.push(msg.payload), {
      leaseMs: 50,
    });
    bus.subscribe('hunter2-idle-topic', (msg) => received.push(msg.payload), {
      maxIdleMs: 50,
    });
    const before = check(bus.exportBusHealth(), 'subscription-expiry');
    assert.equal(before.status, 'pass');
    assert.match(before.detail, /\(lease 0, idle 0\)$/);

    await sleep(200);
    assert.equal(bus.getStats().expiredLeases, 1);
    assert.equal(bus.getStats().idleExpired, 1);
    assert.equal(bus.getStats().totalSubscribers, 0);
    // Both subscribers are gone: publishes reach nobody.
    assert.equal(bus.publish('hunter2-lease-topic', 'hunter2-payload'), 0);
    assert.equal(bus.publish('hunter2-idle-topic', 'hunter2-payload'), 0);
    await flush();
    assert.deepEqual(received, []);

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'subscription-expiry');
    assert.equal(result.status, 'warn');
    assert.match(
      result.detail,
      /^subscription lease\/idle expiries since start: 2 subscription\(s\) auto-unsubscribed \(lease 1, idle 1\) /,
    );
    for (const leaked of ['hunter2-lease-topic', 'hunter2-idle-topic', 'hunter2-payload']) {
      assert.ok(!result.detail.includes(leaked), leaked);
      assert.ok(!result.suggestion.includes(leaked), leaked);
    }
    assert.match(result.suggestion, /renewLease/);
    assert.match(
      result.suggestion,
      /getStats\(\)\.expiredLeases and getStats\(\)\.idleExpired$/,
    );

    // Re-subscribing and receiving again does not clear the
    // cumulative counters: the warning stays.
    bus.subscribe('hunter2-lease-topic', (msg) => received.push(msg.payload));
    assert.equal(bus.publish('hunter2-lease-topic', 'back'), 1);
    await flush();
    assert.deepEqual(received, ['back']);
    assert.equal(bus.getStats().expiredLeases, 1);
    assert.equal(bus.getStats().idleExpired, 1);
    const after = check(bus.exportBusHealth(), 'subscription-expiry');
    assert.equal(after.status, 'warn');
    assert.match(after.detail, /\(lease 1, idle 1\)/);
  } finally {
    await bus.close();
  }
});

test('bus integration: no lease or idle window configured passes as zero expiries', async () => {
  const bus = new EventBus();
  try {
    const received: number[] = [];
    bus.subscribe('t', (msg) => received.push(msg.payload));
    for (let i = 0; i < 10; i++) assert.equal(bus.publish('t', i), 1);
    await flush();
    assert.deepEqual(received, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    assert.equal(bus.getStats().expiredLeases, 0);
    assert.equal(bus.getStats().idleExpired, 0);
    const result = check(bus.exportBusHealth(), 'subscription-expiry');
    assert.equal(result.status, 'pass');
    assert.equal(
      result.detail,
      'no subscription lease/idle expiries: 0 subscription(s) auto-unsubscribed by lease or idle expiry since start (lease 0, idle 0)',
    );
  } finally {
    await bus.close();
  }
});
