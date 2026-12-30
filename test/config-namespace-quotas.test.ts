import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
import type { BusConfigSnapshot, NamespaceQuotaConfig } from '../src/bus.ts';

/**
 * Declarative configuration snapshots: tenant namespace quota rules
 * (EB-726). The top-level `namespaceQuotas` list round-trips the
 * `setNamespaceQuota` rules — hard limits, soft thresholds, and the
 * materialized `windowMs` — in registration order (order is
 * priority: the earliest-registered matching pattern wins) through
 * export / apply / drift, so a restore never silently drops the
 * multi-tenant capacity policy. Only the limits travel — never the
 * accumulated usage, buckets, or shed/warning counters — and
 * applying revised limits to a live rule preserves its usage.
 */

function snapshotWith(
  namespaceQuotas: NamespaceQuotaConfig[],
  namespaces: BusConfigSnapshot['namespaces'] = {},
): BusConfigSnapshot {
  return {
    v: 1,
    exportedAt: 1,
    acl: [],
    namespaces,
    namespaceQuotas,
    publisherRateLimits: {},
    topicRules: {},
  };
}

const ACME = { acme: { allowPublish: true, allowSubscribe: true } };

test('exportBusConfig includes namespaceQuotas in registration order, windowMs materialized', () => {
  const bus = new EventBus();
  bus.createNamespace('acme');
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 2, softMessages: 1 });
  // A '*'-namespace, soft-only rule: no hard limit at all.
  bus.setNamespaceQuota('*', '**', { softBytes: 1024, windowMs: 5_000 });
  bus.setNamespaceQuota('acme', 'acme/billing.**', {
    byteLimit: 4096,
    softBytes: 2048,
    windowMs: 30_000,
  });
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.namespaceQuotas, [
    {
      namespace: 'acme',
      pattern: 'acme/orders.**',
      messageLimit: 2,
      softMessages: 1,
      windowMs: 60_000,
    },
    { namespace: '*', pattern: '**', softBytes: 1024, windowMs: 5_000 },
    {
      namespace: 'acme',
      pattern: 'acme/billing.**',
      byteLimit: 4096,
      softBytes: 2048,
      windowMs: 30_000,
    },
  ]);
  // JSON round-trips exactly; namespace registration is its own section.
  assert.deepEqual(JSON.parse(JSON.stringify(snap)).namespaceQuotas, snap.namespaceQuotas);
  assert.deepEqual(snap.namespaces, ACME);
});

test('applyConfig restores the rules onto a new bus and they really shed', () => {
  const source = new EventBus();
  source.createNamespace('acme');
  source.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 2, softMessages: 1 });
  source.setNamespaceQuota('*', '**', { softBytes: 1024, windowMs: 5_000 });
  const snap = source.exportBusConfig();

  const bus = new EventBus();
  bus.subscribe('**', () => {});
  const result = bus.applyConfig(JSON.parse(JSON.stringify(snap)));
  assert.deepEqual(result.applied, [
    'namespaces["acme"]',
    'namespaceQuotas["acme"]["acme/orders.**"]',
    'namespaceQuotas["*"]["**"]',
  ]);
  assert.deepEqual(bus.exportBusConfig().namespaceQuotas, snap.namespaceQuotas);
  assert.deepEqual(bus.exportBusConfig().namespaces, ACME);
  assert.deepEqual(bus.detectConfigDrift(), []);

  // The restored hard limit is armed, not just recorded — and the
  // earlier-registered acme rule governs over the later '*' rule.
  assert.ok(bus.publish('acme/orders.new', { i: 1 }) > 0);
  assert.ok(bus.publish('acme/orders.new', { i: 2 }) > 0);
  assert.equal(bus.publish('acme/orders.new', { i: 3 }), 0);
  assert.equal(bus.getStats().tenantQuotaShedMessages, 1);
});

test("a restored '*'-namespace rule gates the global bus too", () => {
  const bus = new EventBus();
  bus.subscribe('**', () => {});
  const result = bus.applyConfig(
    snapshotWith([{ namespace: '*', pattern: '**', messageLimit: 1, windowMs: 60_000 }]),
  );
  assert.deepEqual(result.applied, ['namespaceQuotas["*"]["**"]']);
  // Applying quota rules does not register any namespace.
  assert.deepEqual(bus.exportBusConfig().namespaces, {});
  assert.ok(bus.publish('anything', { i: 1 }) > 0);
  assert.equal(bus.publish('other', { i: 2 }), 0);
  assert.equal(bus.getStats().namespaceQuotas[0].sheds, 1);
});

test('registration order is preserved, and a pure reorder applies as one order change', () => {
  const a: NamespaceQuotaConfig = {
    namespace: 'acme',
    pattern: 'acme/a.**',
    messageLimit: 1,
    windowMs: 60_000,
  };
  const b: NamespaceQuotaConfig = {
    namespace: 'acme',
    pattern: 'acme/b.**',
    messageLimit: 2,
    windowMs: 60_000,
  };
  const bus = new EventBus();
  bus.applyConfig(snapshotWith([a, b]));
  assert.deepEqual(bus.exportBusConfig().namespaceQuotas, [a, b]);

  // Same rules, swapped priority: one bare-section order change.
  const result = bus.applyConfig(snapshotWith([b, a]));
  assert.deepEqual(result.applied, ['namespaceQuotas']);
  assert.deepEqual(bus.exportBusConfig().namespaceQuotas, [b, a]);
  assert.deepEqual(bus.detectConfigDrift(), []);

  // Drift against the old order reports the key lists.
  const drift = bus.detectConfigDrift(snapshotWith([a, b]));
  assert.deepEqual(drift, [
    {
      path: 'namespaceQuotas',
      expected: [
        { namespace: 'acme', pattern: 'acme/a.**' },
        { namespace: 'acme', pattern: 'acme/b.**' },
      ],
      actual: [
        { namespace: 'acme', pattern: 'acme/b.**' },
        { namespace: 'acme', pattern: 'acme/a.**' },
      ],
    },
  ]);
});

test('a new rule inserted ahead of surviving rules lands in snapshot order', () => {
  const rule = (pattern: string, messageLimit: number): NamespaceQuotaConfig => ({
    namespace: 'acme',
    pattern,
    messageLimit,
    windowMs: 60_000,
  });
  const bus = new EventBus();
  bus.applyConfig(snapshotWith([rule('acme/a.**', 1), rule('acme/c.**', 3)]));
  // The setter only appends, so the middle insertion also carries an
  // order change to re-sequence the table.
  const result = bus.applyConfig(
    snapshotWith([rule('acme/a.**', 1), rule('acme/b.**', 2), rule('acme/c.**', 3)]),
  );
  assert.deepEqual(result.applied, ['namespaceQuotas["acme"]["acme/b.**"]', 'namespaceQuotas']);
  assert.deepEqual(
    bus.exportBusConfig().namespaceQuotas?.map((q) => q.pattern),
    ['acme/a.**', 'acme/b.**', 'acme/c.**'],
  );
  assert.deepEqual(bus.detectConfigDrift(), []);
});

test('detectConfigDrift reports limit changes and removals', () => {
  const bus = new EventBus();
  bus.applyConfig(
    snapshotWith([
      { namespace: 'acme', pattern: 'acme/a.**', messageLimit: 2, windowMs: 60_000 },
      { namespace: 'acme', pattern: 'acme/b.**', byteLimit: 100, windowMs: 5_000 },
    ]),
  );
  assert.deepEqual(bus.detectConfigDrift(), []);

  bus.setNamespaceQuota('acme', 'acme/a.**', { messageLimit: 5 });
  bus.clearNamespaceQuota('acme', 'acme/b.**');
  const drift = bus.detectConfigDrift();
  assert.equal(drift.length, 2);
  assert.equal(drift[0].path, 'namespaceQuotas["acme"]["acme/a.**"]');
  assert.deepEqual(drift[0].expected, {
    namespace: 'acme',
    pattern: 'acme/a.**',
    messageLimit: 2,
    windowMs: 60_000,
  });
  assert.deepEqual(drift[0].actual, {
    namespace: 'acme',
    pattern: 'acme/a.**',
    messageLimit: 5,
    windowMs: 60_000,
  });
  assert.equal(drift[1].path, 'namespaceQuotas["acme"]["acme/b.**"]');
  assert.deepEqual(drift[1].expected, {
    namespace: 'acme',
    pattern: 'acme/b.**',
    byteLimit: 100,
    windowMs: 5_000,
  });
  assert.equal(drift[1].actual, undefined);
});

test('applying revised limits preserves accumulated usage, sheds, and warnings', () => {
  const bus = new EventBus();
  const ns = bus.createNamespace('acme');
  ns.subscribe('orders.**', () => {});
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 2, softMessages: 2 });
  assert.ok(ns.publish('orders.new', { i: 1 }) > 0);
  assert.ok(ns.publish('orders.new', { i: 2 }) > 0);
  assert.equal(ns.publish('orders.new', { i: 3 }), 0);
  const before = bus.getStats().namespaceQuotas[0];
  assert.equal(before.usedMessages, 2);
  assert.equal(before.sheds, 1);
  assert.equal(before.warnings, 1);

  const result = bus.applyConfig(
    snapshotWith(
      [
        {
          namespace: 'acme',
          pattern: 'acme/orders.**',
          messageLimit: 3,
          softMessages: 2,
          windowMs: 60_000,
        },
      ],
      ACME,
    ),
  );
  assert.deepEqual(result.applied, ['namespaceQuotas["acme"]["acme/orders.**"]']);
  // The limit moved; the window and counters did not reset.
  const after = bus.getStats().namespaceQuotas[0];
  assert.equal(after.messageLimit, 3);
  assert.equal(after.usedMessages, 2);
  assert.equal(after.sheds, 1);
  assert.equal(after.warnings, 1);
  // One more admitted publish fills the revised limit, then sheds.
  assert.ok(ns.publish('orders.new', { i: 4 }) > 0);
  assert.equal(ns.publish('orders.new', { i: 5 }), 0);
  assert.equal(bus.getStats().namespaceQuotas[0].sheds, 2);
});

test('export excludes usage state even after traffic and sheds', () => {
  const bus = new EventBus();
  bus.createNamespace('acme');
  bus.subscribe('**', () => {});
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 1, softMessages: 1 });
  bus.publish('acme/orders.new', { i: 1 });
  bus.publish('acme/orders.new', { i: 2 });
  const snap = bus.exportBusConfig();
  assert.deepEqual(snap.namespaceQuotas, [
    {
      namespace: 'acme',
      pattern: 'acme/orders.**',
      messageLimit: 1,
      softMessages: 1,
      windowMs: 60_000,
    },
  ]);
  const json = JSON.stringify(snap);
  for (const leaked of ['"usedMessages"', '"usedBytes"', '"sheds"', '"warnings"', '"buckets"']) {
    assert.ok(!json.includes(leaked), leaked);
  }
});

test('applyConfig removing the rule clears it; an old snapshot without the section does too', () => {
  const bus = new EventBus();
  bus.createNamespace('acme');
  bus.subscribe('**', () => {});
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 1 });
  assert.ok(bus.publish('acme/orders.new', { i: 1 }) > 0);
  assert.equal(bus.publish('acme/orders.new', { i: 2 }), 0);

  const result = bus.applyConfig(snapshotWith([], ACME));
  assert.deepEqual(result.applied, ['namespaceQuotas["acme"]["acme/orders.**"]']);
  assert.deepEqual(bus.exportBusConfig().namespaceQuotas, []);
  assert.equal(bus.getStats().namespaceQuotas.length, 0);
  assert.ok(bus.publish('acme/orders.new', { i: 3 }) > 0);

  // A pre-EB-726 snapshot has no namespaceQuotas section at all: it
  // still applies cleanly, and the absent section means no rules.
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 1 });
  const oldSnapshot: BusConfigSnapshot = {
    v: 1,
    exportedAt: 1,
    acl: [],
    namespaces: ACME,
    publisherRateLimits: {},
    topicRules: {},
  };
  const oldResult = bus.applyConfig(oldSnapshot);
  assert.deepEqual(oldResult.applied, ['namespaceQuotas["acme"]["acme/orders.**"]']);
  assert.deepEqual(bus.exportBusConfig().namespaceQuotas, []);
});

test('dryRun reports the rule change without mutating', () => {
  const bus = new EventBus();
  bus.setNamespaceQuota('acme', 'acme/a.**', { messageLimit: 2 });
  const result = bus.applyConfig(
    snapshotWith([
      { namespace: 'acme', pattern: 'acme/a.**', messageLimit: 5, windowMs: 60_000 },
    ]),
    { dryRun: true },
  );
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.applied, []);
  assert.deepEqual(result.changes, [
    {
      path: 'namespaceQuotas["acme"]["acme/a.**"]',
      kind: 'namespaceQuota',
      before: { namespace: 'acme', pattern: 'acme/a.**', messageLimit: 2, windowMs: 60_000 },
      after: { namespace: 'acme', pattern: 'acme/a.**', messageLimit: 5, windowMs: 60_000 },
    },
  ]);
  assert.deepEqual(bus.exportBusConfig().namespaceQuotas, [
    { namespace: 'acme', pattern: 'acme/a.**', messageLimit: 2, windowMs: 60_000 },
  ]);
});

test('snapshots with illegal namespaceQuotas values are rejected without mutating', () => {
  const bus = new EventBus();
  bus.setNamespaceQuota('acme', 'acme/a.**', { messageLimit: 2 });
  const illegal: unknown[] = [
    'acme',
    {},
    [null],
    ['acme/a.**'],
    // No limit/threshold at all.
    [{ namespace: 'acme', pattern: 'acme/a.**', windowMs: 60_000 }],
    [{ namespace: 'acme', pattern: 'acme/a.**' }],
    [{ namespace: '', pattern: 'acme/a.**', messageLimit: 1, windowMs: 60_000 }],
    [{ namespace: 'a/b', pattern: 'acme/a.**', messageLimit: 1, windowMs: 60_000 }],
    [{ namespace: 'ac*me', pattern: 'acme/a.**', messageLimit: 1, windowMs: 60_000 }],
    [{ namespace: 'acme', pattern: '', messageLimit: 1, windowMs: 60_000 }],
    [{ namespace: 'acme', messageLimit: 1, windowMs: 60_000 }],
    [{ pattern: 'acme/a.**', messageLimit: 1, windowMs: 60_000 }],
    [{ namespace: 'acme', pattern: 'acme/a.**', messageLimit: -1, windowMs: 60_000 }],
    [{ namespace: 'acme', pattern: 'acme/a.**', messageLimit: 1.5, windowMs: 60_000 }],
    [{ namespace: 'acme', pattern: 'acme/a.**', byteLimit: '100', windowMs: 60_000 }],
    [{ namespace: 'acme', pattern: 'acme/a.**', softMessages: NaN, windowMs: 60_000 }],
    [{ namespace: 'acme', pattern: 'acme/a.**', softBytes: Infinity, windowMs: 60_000 }],
    [{ namespace: 'acme', pattern: 'acme/a.**', messageLimit: 1, windowMs: 0 }],
    [{ namespace: 'acme', pattern: 'acme/a.**', messageLimit: 1, windowMs: -5 }],
    [{ namespace: 'acme', pattern: 'acme/a.**', messageLimit: 1, windowMs: NaN }],
    [{ namespace: 'acme', pattern: 'acme/a.**', messageLimit: 1 }],
    // Duplicate (namespace, pattern) entries.
    [
      { namespace: 'acme', pattern: 'acme/a.**', messageLimit: 1, windowMs: 60_000 },
      { namespace: 'acme', pattern: 'acme/a.**', messageLimit: 2, windowMs: 60_000 },
    ],
  ];
  for (const value of illegal) {
    assert.throws(
      () =>
        bus.applyConfig({
          ...snapshotWith([]),
          namespaceQuotas: value as never,
        }),
      (err) => err instanceof TypeError || err instanceof RangeError,
      JSON.stringify(value),
    );
  }
  assert.deepEqual(bus.exportBusConfig().namespaceQuotas, [
    { namespace: 'acme', pattern: 'acme/a.**', messageLimit: 2, windowMs: 60_000 },
  ]);
});
