/**
 * Doctor `tenant-quotas` check (EB-592): the per-(namespace,
 * topic-pattern) tenant quotas EB-162 snapshots into
 * `getStats().namespaceQuotas` were invisible to the health report —
 * a tenant at its hard limit had its publishes shed in the admission
 * phase (`'tenant-quota'`) while `exportBusHealth()` still reported
 * healthy. This item consumes the snapshot in the diagnosis: a rule
 * at its hard message/byte limit warns (shedding now), a rule at its
 * soft threshold warns (shedding imminent), everything below the
 * thresholds passes. Grading reads current-window usage only —
 * lifetime sheds/warnings are evidence in the detail, never the
 * grade, so a warn clears once usage drops back under the limits.
 * Still one `tenant-quotas` check, still read-only, no audit action,
 * no endpoint, no counter, no `DoctorOptions` threshold.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, type TenantQuotaUsage } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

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

/** One tenant-quota usage row, all counters zero unless overridden. */
function quota(overrides: Partial<TenantQuotaUsage> = {}): TenantQuotaUsage {
  return {
    namespace: 'acme',
    pattern: 'acme/orders.**',
    windowMs: 60_000,
    usedMessages: 0,
    usedBytes: 0,
    sheds: 0,
    warnings: 0,
    ...overrides,
  };
}

/** The pass wording when no quota rule exists. */
const NO_QUOTAS_DETAIL = 'no namespace tenant quotas configured';

test('a rule at its hard message limit warns even when every other check passes', () => {
  const report = diagnoseBusHealth(
    baseInput({
      namespaceQuotas: [quota({ usedMessages: 2, messageLimit: 2, sheds: 1 })],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'tenant-quotas');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /at the hard limit/);
  assert.match(result.detail, /namespace "acme" pattern "acme\/orders\.\*\*": 2\/2 messages/);
  assert.match(result.detail, /1 shed\(s\), 0 warning\(s\) lifetime/);
  assert.match(result.suggestion, /setNamespaceQuota/);
  assert.match(result.suggestion, /clearNamespaceQuota/);
  assert.match(result.suggestion, /getStats\(\)\.namespaceQuotas/);
  // The rest of the report stays green: the quota warn is not masked
  // by, and does not mask, the other checks.
  for (const c of report.checks) {
    if (c.name !== 'tenant-quotas') assert.equal(c.status, 'pass', c.name);
  }
});

test('a rule at its hard byte limit warns', () => {
  const report = diagnoseBusHealth(
    baseInput({
      namespaceQuotas: [quota({ usedMessages: 1, usedBytes: 512, byteLimit: 512, sheds: 2 })],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'tenant-quotas');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /512\/512 bytes/);
});

test('a rule at only its soft threshold warns (shedding imminent, not yet shedding)', () => {
  const report = diagnoseBusHealth(
    baseInput({
      namespaceQuotas: [
        quota({ usedMessages: 8, messageLimit: 10, softMessages: 8, warnings: 1 }),
      ],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'tenant-quotas');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /at the soft threshold/);
  assert.match(result.detail, /8\/10 messages/);
  assert.match(result.detail, /1 warning\(s\) lifetime/);
});

test('usage below every threshold passes', () => {
  const report = diagnoseBusHealth(
    baseInput({
      namespaceQuotas: [
        quota({ usedMessages: 3, messageLimit: 10, softMessages: 8, usedBytes: 100, byteLimit: 1000 }),
      ],
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'tenant-quotas');
  assert.equal(result.status, 'pass');
  assert.equal(result.detail, '1 namespace tenant quota(s), all within soft and hard limits');
  assert.equal(result.suggestion, 'none');
});

test('no rules, or the field missing from an old snapshot, passes with unchanged wording', () => {
  for (const input of [baseInput({ namespaceQuotas: [] }), baseInput()]) {
    const report = diagnoseBusHealth(input);
    assert.equal(report.status, 'healthy');
    const result = check(report, 'tenant-quotas');
    assert.equal(result.status, 'pass');
    assert.equal(result.detail, NO_QUOTAS_DETAIL);
    assert.equal(result.suggestion, 'none');
  }
});

test('lifetime sheds alone never warn once usage is back under the limits', () => {
  const report = diagnoseBusHealth(
    baseInput({
      namespaceQuotas: [quota({ usedMessages: 1, messageLimit: 10, sheds: 41, warnings: 3 })],
    }),
  );
  assert.equal(report.status, 'healthy');
  assert.equal(check(report, 'tenant-quotas').status, 'pass');
});

test('multiple pressing rules are all listed in the detail', () => {
  const report = diagnoseBusHealth(
    baseInput({
      namespaceQuotas: [
        quota({ usedMessages: 5, messageLimit: 5, sheds: 2 }),
        quota({
          namespace: 'globex',
          pattern: 'globex/billing.**',
          usedMessages: 9,
          messageLimit: 10,
          softMessages: 9,
          warnings: 1,
        }),
        quota({ namespace: 'initech', pattern: 'initech/**', usedMessages: 1, messageLimit: 100 }),
      ],
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'tenant-quotas');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /namespace "acme" pattern "acme\/orders\.\*\*": 5\/5 messages/);
  assert.match(result.detail, /namespace "globex" pattern "globex\/billing\.\*\*": 9\/10 messages/);
  assert.doesNotMatch(result.detail, /initech/);
});

test('exportBusHealth warns end to end once a live quota hits its hard limit', async () => {
  const bus = new EventBus();
  const ns = bus.createNamespace('acme');
  ns.subscribe('orders.**', () => {});
  bus.setNamespaceQuota('acme', 'acme/orders.**', { messageLimit: 2 });
  assert.ok(ns.publish('orders.new', { i: 1 }) > 0);
  assert.ok(ns.publish('orders.new', { i: 2 }) > 0);
  await flush();

  const report = bus.exportBusHealth();
  assert.equal(report.status, 'degraded');
  const result = check(report, 'tenant-quotas');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /namespace "acme" pattern "acme\/orders\.\*\*": 2\/2 messages/);
  assert.match(result.detail, /0 shed\(s\)/);
});
