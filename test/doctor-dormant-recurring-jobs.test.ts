/**
 * Doctor `dormant-recurring-jobs` check (EB-711): recurring cron
 * jobs (`scheduleRecurring`) rebuilt from the durable log after a
 * restart are dormant — the payload factory is in-process state,
 * so the entry has no timer and never fires — yet
 * `getStats().recurringJobs.jobs` carried the flag while the
 * doctor never graded it, so an application that forgot to
 * re-register its cron jobs at startup lost them silently while
 * `exportBusHealth()` reported healthy. Live family: any dormant
 * entry warns, never fails, and self-clears when the same
 * (topic, cron) is re-registered (supersede); deliberately
 * paused jobs are operator holds and are never counted, and
 * error/trigger totals are not graded. Rows carry id / topic /
 * cron only (at most five listed) — never payloads or factories.
 * Read-only: dormant rebuild / supersede / cancel semantics are
 * unchanged.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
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

const freshDir = () => mkdtempSync(join(tmpdir(), 'eb-doctor-dormant-'));

test('an old snapshot without the field passes (absent means pre-EB-711)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'dormant-recurring-jobs');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no dormant recurring jobs: no rows in this snapshot (it predates EB-711; live stats always carry them, empty when no restart-rebuilt cron job is waiting for re-registration)',
  );
  assert.equal(result.suggestion, 'none');
});

test('zero dormant rows pass with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({ dormantRecurringJobs: { count: 0, rows: [] } }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'dormant-recurring-jobs');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'no dormant recurring jobs: every recurring cron job is live or deliberately paused (paused jobs are operator holds and are not graded here)',
  );
  assert.equal(result.suggestion, 'none');
});

test('dormant rows warn degraded with exact detail and suggestion', () => {
  const report = diagnoseBusHealth(
    baseInput({
      dormantRecurringJobs: {
        count: 2,
        rows: [
          { id: 'recurring-1', topic: 'tick', cron: '* * * * *' },
          { id: 'recurring-2', topic: 'digest.daily', cron: '0 9 * * *' },
        ],
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'dormant-recurring-jobs');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    '2 dormant recurring job(s) rebuilt from the durable log after a restart have no timer and will never fire — the payload factory is in-process state and could not be restored, and cancelRecurringJob returns false while reviseRecurringJob / setRecurringJobPaused throw for dormant ids, so re-registration is the only way back: id "recurring-1" topic "tick" cron "* * * * *"; id "recurring-2" topic "digest.daily" cron "0 9 * * *"',
  );
  assert.equal(
    result.suggestion,
    're-register each dormant job at startup with scheduleRecurring on the same (topic, cron) so it supersedes the dormant entry, and reconcile the startup registration list against the durableLogDir recovery inventory (getStats().recurringJobs.jobs) so no cron job is silently dropped across a restart',
  );
  for (const c of report.checks) {
    if (c.name !== 'dormant-recurring-jobs') {
      assert.equal(c.status, 'pass', c.name);
    }
  }
});

test('more than five dormant rows list five and count the rest; still only warn', () => {
  const rows = Array.from({ length: 8 }, (_, i) => ({
    id: `recurring-${i + 1}`,
    topic: `job.${i + 1}`,
    cron: '* * * * *',
  }));
  const report = diagnoseBusHealth(
    baseInput({ dormantRecurringJobs: { count: rows.length, rows } }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'dormant-recurring-jobs');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /^8 dormant recurring job\(s\)/);
  assert.match(result.detail, /id "recurring-5" topic "job\.5"/);
  assert.doesNotMatch(result.detail, /recurring-6/);
  assert.match(result.detail, /; and 3 more$/);
});

test('the check sits after rpc-timeouts, before slow-handler-invocations, in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 69);
  assert.equal(names.indexOf('dormant-recurring-jobs'), names.indexOf('rpc-timeouts') + 1);
  assert.equal(names.indexOf('slow-handler-invocations'), names.indexOf('dormant-recurring-jobs') + 1);
});

test('a real durable restart degrades exportBusHealth until re-registration', async () => {
  const dir = freshDir();
  const clock = { nowMs: Date.UTC(2024, 0, 15, 10, 30, 0) };
  const now = () => clock.nowMs;
  const bus = new EventBus({ now, durableLogDir: dir });
  const handle = bus.scheduleRecurring('tick', () => 'x', '* * * * *');
  assert.equal(check(bus.exportBusHealth(), 'dormant-recurring-jobs').status, 'pass');

  // A second bus over the same durable log is the restart: the job
  // is rebuilt dormant (closing the first bus would tombstone it).
  const bus2 = new EventBus({ now, durableLogDir: dir });
  try {
    assert.equal(bus2.getStats().recurringJobs.jobs[0].dormant, true);
    const report = bus2.exportBusHealth();
    assert.equal(report.status, 'degraded');
    const result = check(report, 'dormant-recurring-jobs');
    assert.equal(result.status, 'warn');
    assert.match(result.detail, new RegExp(`id "${handle.id}" topic "tick" cron "\\* \\* \\* \\* \\*"`));

    // Re-registering the same (topic, cron) supersedes the dormant
    // entry and the live check self-clears.
    bus2.scheduleRecurring('tick', () => 'y', '* * * * *');
    const cleared = bus2.exportBusHealth();
    assert.equal(check(cleared, 'dormant-recurring-jobs').status, 'pass');
    assert.equal(cleared.status, 'healthy');
  } finally {
    await bus2.close();
  }
});

test('a deliberately paused job is not counted as dormant', async () => {
  const bus = new EventBus();
  try {
    const handle = bus.scheduleRecurring('tick', () => 'x', '* * * * *');
    bus.setRecurringJobPaused(handle.id, true);
    assert.equal(bus.getStats().recurringJobs.jobs[0].paused, true);
    const report = bus.exportBusHealth();
    assert.equal(check(report, 'dormant-recurring-jobs').status, 'pass');
    assert.equal(report.status, 'healthy');
  } finally {
    await bus.close();
  }
});
