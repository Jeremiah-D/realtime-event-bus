/**
 * Doctor `authz-denied` check (EB-656): publish/subscribe operations
 * denied by the broker-level ACL are counted in
 * `getStats().authzDenied` — "the security-relevant counter: a spike
 * here is an unauthorized-access probe worth alerting on" — but that
 * counter never reached the doctor, so a probe (or a misconfigured
 * rule refusing legitimate traffic) left `exportBusHealth()`
 * reporting healthy. Cumulative warn family (EB-646/652): any count
 * above zero warns, never auto-clears, no threshold, never fails.
 * Detail carries the count only — never the pattern, publisher, or
 * payload of a denied operation. Read-only: ACL verdicts and the
 * `onAuthzDenied` audit semantics are unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, AclDeniedError, type AuthzDeniedEvent } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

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

test('an old snapshot without the field passes (absent means pre-EB-656)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'authz-denied');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no ACL authorization denials: no counter in this snapshot (it predates EB-656; live stats always carry it, zero when no publish/subscribe operation has been denied by the ACL)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero denials passes with exact detail', () => {
  const report = diagnoseBusHealth(baseInput({ authzDenied: 0 }));
  assert.equal(report.status, 'healthy');
  const result = check(report, 'authz-denied');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no ACL authorization denials: 0 publish/subscribe operation(s) denied by the ACL since start',
  );
  assert.equal(result.suggestion, 'none');
});

test('cumulative denials warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(baseInput({ authzDenied: 7 }));
  assert.equal(report.status, 'degraded');
  const result = check(report, 'authz-denied');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'ACL authorization denials since start: 7 publish/subscribe operation(s) denied by the broker-level ACL — a spike can be an unauthorized-access probe (or a misconfigured rule refusing legitimate traffic); denied publishes never reached subscribers and denied subscribes never registered',
  );
  assert.equal(
    result.suggestion,
    'review the ACL rules (setAclRules/setAclPolicies) and the onAuthzDenied audit events to tell an unauthorized-access probe from a misconfigured rule refusing legitimate traffic — the counter is cumulative and does not auto-clear — and compare getStats().authzDenied',
  );
  for (const c of report.checks) {
    if (c.name !== 'authz-denied') assert.equal(c.status, 'pass', c.name);
  }
});

test('a single denial already warns (no threshold, never fail)', () => {
  const one = diagnoseBusHealth(baseInput({ authzDenied: 1 }));
  assert.equal(one.status, 'degraded');
  assert.equal(check(one, 'authz-denied').status, 'warn');
  const huge = diagnoseBusHealth(baseInput({ authzDenied: 1_000_000 }));
  assert.equal(huge.status, 'degraded');
  assert.equal(check(huge, 'authz-denied').status, 'warn');
});

test('the check sits after rebalance-listener-errors in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 42);
  assert.equal(
    names.indexOf('authz-denied'),
    names.indexOf('rebalance-listener-errors') + 1,
  );
  assert.equal(names.indexOf('transform-errors'), names.indexOf('authz-denied') + 1);
});

test('bus integration: an ACL-denied publish counts into the doctor, count only', async () => {
  const authzEvents: AuthzDeniedEvent[] = [];
  const bus = new EventBus({
    acl: { rules: [{ pattern: 'admin.**', publish: 'deny' }] },
    onAuthzDenied: (e) => authzEvents.push(e),
  });
  try {
    const received: unknown[] = [];
    bus.subscribe('admin.**', (msg) => received.push(msg.payload));
    assert.equal(bus.getStats().authzDenied, 0);
    assert.equal(check(bus.exportBusHealth(), 'authz-denied').status, 'pass');

    assert.equal(
      bus.publish('admin.secret-probe', { token: 'hunter2-probe' }, { publisherId: 'svc-prober' }),
      0,
    );
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(received, []);
    assert.equal(bus.getStats().authzDenied, 1);
    // The audit hook still fires exactly as before (semantics unchanged).
    assert.equal(authzEvents.length, 1);
    assert.equal(authzEvents[0].action, 'publish');

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'authz-denied');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^ACL authorization denials since start: 1 /);
    // Count only: no pattern/topic, publisher, or payload leaks.
    for (const leak of ['admin.secret-probe', 'admin.**', 'svc-prober', 'hunter2-probe']) {
      assert.ok(!result.detail.includes(leak), `detail must not contain ${leak}`);
      assert.ok(!result.suggestion.includes(leak), `suggestion must not contain ${leak}`);
    }
    assert.match(result.suggestion, /setAclRules\/setAclPolicies/);
    assert.match(result.suggestion, /onAuthzDenied/);
    assert.match(result.suggestion, /getStats\(\)\.authzDenied$/);
  } finally {
    await bus.close();
  }
});

test('bus integration: an ACL-denied subscribe counts into the doctor', async () => {
  const authzEvents: AuthzDeniedEvent[] = [];
  const bus = new EventBus({
    acl: { rules: [{ pattern: 'admin.**', subscribe: 'deny' }] },
    onAuthzDenied: (e) => authzEvents.push(e),
  });
  try {
    assert.equal(check(bus.exportBusHealth(), 'authz-denied').status, 'pass');
    assert.throws(() => bus.subscribe('admin.cmd', () => {}), AclDeniedError);
    assert.equal(bus.getStats().authzDenied, 1);
    assert.equal(authzEvents.length, 1);
    assert.equal(authzEvents[0].action, 'subscribe');

    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'authz-denied');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, /^ACL authorization denials since start: 1 /);
    assert.ok(!result.detail.includes('admin.cmd'), 'detail must not contain the pattern');
  } finally {
    await bus.close();
  }
});

test('bus integration: publish and subscribe denials accumulate and never auto-clear', async () => {
  const bus = new EventBus({
    acl: { rules: [{ pattern: 'admin.**', publish: 'deny', subscribe: 'deny' }] },
  });
  try {
    assert.equal(bus.publish('admin.cmd', { a: 1 }), 0);
    assert.throws(() => bus.subscribe('admin.cmd', () => {}), AclDeniedError);
    assert.equal(bus.getStats().authzDenied, 2);
    assert.match(
      check(bus.exportBusHealth(), 'authz-denied').detail,
      /^ACL authorization denials since start: 2 /,
    );

    // Allowed traffic afterwards neither increments nor clears the warn.
    const received: unknown[] = [];
    bus.subscribe('market.btc', (msg) => received.push(msg.payload));
    assert.equal(bus.publish('market.btc', { b: 2 }), 1);
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(received, [{ b: 2 }]);
    assert.equal(bus.getStats().authzDenied, 2);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'degraded');
    assert.equal(check(report, 'authz-denied').status, 'warn');
  } finally {
    await bus.close();
  }
});

test('bus integration: allowed publish/subscribe traffic stays pass at zero', async () => {
  const bus = new EventBus({
    acl: {
      defaultPolicy: 'deny',
      rules: [{ pattern: 'market.**', publish: 'allow', subscribe: 'allow' }],
    },
  });
  try {
    const received: unknown[] = [];
    bus.subscribe('market.btc', (msg) => received.push(msg.payload));
    assert.equal(bus.publish('market.btc', { b: 2 }), 1);
    await new Promise<void>((resolve) => setImmediate(resolve));
    assert.deepEqual(received, [{ b: 2 }]);
    assert.equal(bus.getStats().authzDenied, 0);
    const report = bus.exportBusHealth();
    assert.equal(report.status, 'healthy');
    assert.equal(
      check(report, 'authz-denied').detail,
      'no ACL authorization denials: 0 publish/subscribe operation(s) denied by the ACL since start',
    );
  } finally {
    await bus.close();
  }
});
