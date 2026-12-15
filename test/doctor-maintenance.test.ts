/**
 * Doctor `maintenance-mode` check (EB-638): maintenance mode (EB-158)
 * refuses every fresh publish bus-wide, yet the doctor never read it —
 * a forgotten maintenance window still reported healthy, worse than
 * the shed-mode topic pause EB-625 grades fail. This item grades the
 * live flag: active fails with the operator reason and the cumulative
 * shed count as evidence; inactive or absent (old snapshot) passes,
 * and the shed count alone never grades (the EB-622 trips rule).
 * Read-only: no autoRemediate auto-exit, no new threshold or counter.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus } from '../src/bus.ts';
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

test('an old snapshot without the field passes (absent means inactive)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'maintenance-mode');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'maintenance mode inactive: fresh publishes are admitted normally (0 publish(es) shed by maintenance since start)',
  );
  assert.equal(result.suggestion, 'none');
});

test('inactive maintenance passes with the exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ maintenance: { active: false, rejectedMessages: 0 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'maintenance-mode');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'maintenance mode inactive: fresh publishes are admitted normally (0 publish(es) shed by maintenance since start)',
  );
  assert.equal(result.suggestion, 'none');
});

test('active maintenance fails and makes the report critical', () => {
  const report = diagnoseBusHealth(
    baseInput({ maintenance: { active: true, rejectedMessages: 0 } }),
  );
  assert.equal(report.status, 'critical');
  const result = check(report, 'maintenance-mode');
  assert.equal(result.status, 'fail');
  assert.equal(
    result.detail,
    'maintenance mode ACTIVE: all fresh publishes are being rejected (0 shed since start)',
  );
  assert.match(result.suggestion, /exitMaintenance\(\)/);
  assert.match(result.suggestion, /getStats\(\)\.maintenance/);
  for (const c of report.checks) {
    if (c.name !== 'maintenance-mode') assert.equal(c.status, 'pass', c.name);
  }
});

test('the operator reason rides the fail detail', () => {
  const report = diagnoseBusHealth(
    baseInput({
      maintenance: { active: true, reason: 'deploying v2', rejectedMessages: 3 },
    }),
  );
  const result = check(report, 'maintenance-mode');
  assert.equal(result.status, 'fail');
  assert.equal(
    result.detail,
    'maintenance mode ACTIVE: reason "deploying v2": all fresh publishes are being rejected (3 shed since start)',
  );
});

test('inactive with lifetime sheds still passes (count is evidence, not the grade)', () => {
  const report = diagnoseBusHealth(
    baseInput({ maintenance: { active: false, rejectedMessages: 42 } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'maintenance-mode');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'maintenance mode inactive: fresh publishes are admitted normally (42 publish(es) shed by maintenance since start)',
  );
});

test('the check sits immediately after paused-topics', () => {
  const names = diagnoseBusHealth(baseInput()).checks.map((c) => c.name);
  assert.equal(names.indexOf('maintenance-mode'), names.indexOf('paused-topics') + 1);
});

test('bus integration: enter fails, shed count accrues, exit passes again', (t) => {
  const bus = new EventBus();
  t.after(() => bus.close());

  assert.equal(check(bus.exportBusHealth(), 'maintenance-mode').status, 'pass');

  bus.enterMaintenance('upgrade');
  assert.equal(bus.publish('orders.created', { id: 1 }), 0);
  assert.equal(bus.publish('orders.created', { id: 2 }), 0);
  const during = bus.exportBusHealth();
  assert.equal(during.status, 'critical');
  const failed = check(during, 'maintenance-mode');
  assert.equal(failed.status, 'fail');
  assert.equal(
    failed.detail,
    'maintenance mode ACTIVE: reason "upgrade": all fresh publishes are being rejected (2 shed since start)',
  );

  bus.exitMaintenance();
  const after = bus.exportBusHealth();
  assert.equal(after.status, 'healthy');
  const passed = check(after, 'maintenance-mode');
  assert.equal(passed.status, 'pass');
  assert.equal(
    passed.detail,
    'maintenance mode inactive: fresh publishes are admitted normally (2 publish(es) shed by maintenance since start)',
  );
});
