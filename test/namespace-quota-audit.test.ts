/**
 * Namespace tenant quota set/clear audit (EB-593): installing or
 * removing a quota rule writes `tenant_quota_set` /
 * `tenant_quota_cleared` into the subscription audit log, so a later
 * shed can be attributed to the operator who changed the limits.
 * Only the limits are recorded — never usage, payloads, or keys.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';

test('set audits the new limits with previous null on first install', () => {
  const bus = new EventBus();
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 2, softMessages: 2 }, 'ops');
  const audit = bus.getSubscriptionAudit({ action: 'tenant_quota_set' });
  assert.equal(audit.length, 1);
  assert.equal(audit[0].actor, 'ops');
  assert.deepEqual(audit[0].detail, {
    namespace: 'acme',
    pattern: 'acme/orders.**',
    messageLimit: 2,
    softMessages: 2,
    windowMs: 60000,
    previous: null,
  });
});

test('re-set audits previous limits and keeps usage and sheds', () => {
  const bus = new EventBus();
  const ns = bus.createNamespace('acme');
  ns.subscribe('orders.**', () => {});
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 2 });
  ns.publish('orders.new', { i: 1 });
  ns.publish('orders.new', { i: 2 });
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 1 }, 'ops');
  const audit = bus.getSubscriptionAudit({ action: 'tenant_quota_set' });
  assert.equal(audit.length, 2);
  assert.deepEqual(audit[1].detail, {
    namespace: 'acme',
    pattern: 'acme/orders.**',
    messageLimit: 1,
    windowMs: 60000,
    previous: { messageLimit: 2, windowMs: 60000 },
  });
  // The tightened limit bites immediately: usage is retained, so the
  // next publish sheds against the new limit.
  assert.equal(ns.publish('orders.new', { i: 3 }), 0);
  const q = bus.getStats().namespaceQuotas[0];
  assert.equal(q.usedMessages, 2);
  assert.equal(q.messageLimit, 1);
  assert.equal(q.sheds, 1);
});

test('clear audits the removed limits', () => {
  const bus = new EventBus();
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 5, byteLimit: 1000 }, 'ops');
  assert.equal(bus.clearNamespaceQuota('acme', 'acme/orders.**', 'ops'), true);
  const audit = bus.getSubscriptionAudit({ action: 'tenant_quota_cleared' });
  assert.equal(audit.length, 1);
  assert.equal(audit[0].actor, 'ops');
  assert.deepEqual(audit[0].detail, {
    namespace: 'acme',
    pattern: 'acme/orders.**',
    messageLimit: 5,
    byteLimit: 1000,
    windowMs: 60000,
  });
  assert.equal(bus.getStats().namespaceQuotas.length, 0);
});

test('clear with no rule returns false with no audit', () => {
  const bus = new EventBus();
  assert.equal(bus.clearNamespaceQuota('acme', 'acme/orders.**'), false);
  assert.equal(bus.getSubscriptionAudit({ action: 'tenant_quota_cleared' }).length, 0);
});

test('a bad actor throws RangeError and installs or removes nothing with no audit', () => {
  const bus = new EventBus();
  assert.throws(
    () => bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 2 }, ''),
    RangeError,
  );
  assert.equal(bus.getStats().namespaceQuotas.length, 0);
  assert.equal(bus.getSubscriptionAudit({ action: 'tenant_quota_set' }).length, 0);
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 2 });
  assert.throws(() => bus.clearNamespaceQuota('acme', 'acme/orders.**', ''), RangeError);
  assert.equal(bus.getStats().namespaceQuotas.length, 1);
  assert.equal(bus.getSubscriptionAudit({ action: 'tenant_quota_cleared' }).length, 0);
});

test('illegal options throw RangeError with no audit and the live rule untouched', () => {
  const bus = new EventBus();
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 2 });
  assert.throws(
    () => bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: -1 }),
    RangeError,
  );
  assert.throws(() => bus.setNamespaceQuota('acme', 'acme/orders.**', {}), RangeError);
  assert.throws(
    () => bus.setNamespaceQuota('acme', 'acme/orders.**', { windowMs: 0, messageLimit: 2 }),
    RangeError,
  );
  assert.equal(bus.getSubscriptionAudit({ action: 'tenant_quota_set' }).length, 1);
  const q = bus.getStats().namespaceQuotas[0];
  assert.equal(q.messageLimit, 2);
  assert.equal(q.windowMs, 60000);
});

test('getSubscriptionAudit returns both actions with complete detail keys', () => {
  const bus = new EventBus();
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 2, softBytes: 512 });
  bus.clearNamespaceQuota('acme', 'acme/orders.**');
  const audit = bus.getSubscriptionAudit({ action: ['tenant_quota_set', 'tenant_quota_cleared'] });
  assert.equal(audit.length, 2);
  assert.deepEqual(
    audit.map((e) => e.action),
    ['tenant_quota_set', 'tenant_quota_cleared'],
  );
  assert.deepEqual(Object.keys(audit[0].detail!).sort(), [
    'messageLimit',
    'namespace',
    'pattern',
    'previous',
    'softBytes',
    'windowMs',
  ]);
  assert.deepEqual(Object.keys(audit[1].detail!).sort(), [
    'messageLimit',
    'namespace',
    'pattern',
    'softBytes',
    'windowMs',
  ]);
});
