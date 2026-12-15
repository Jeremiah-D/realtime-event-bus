/**
 * Doctor `cluster-bridge-connectivity` check (EB-641): a cluster link
 * that connected then dropped (local-only on cached routes) and an
 * unhealthy bridge transport (outbound mirroring paused) never
 * reached the doctor, so a bus degraded to local mode still reported
 * healthy. This item grades the live state only: degraded cluster /
 * unhealthy bridge warn (local delivery continues, so never fail);
 * absent, not-yet-connected, disabled, and healthy-with-failures all
 * pass. Cumulative forward/receive counters are evidence, never the
 * criterion. Read-only: no reconnect/self-heal, no new threshold.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventBus, type BridgeEnvelope, type BridgeTransport } from '../src/bus.ts';
import { diagnoseBusHealth, type DoctorInput } from '../src/doctor.ts';

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

function check(report: { checks: Array<{ name: string }> }, name: string) {
  const found = report.checks.find((c) => c.name === name);
  assert.ok(found, `expected a "${name}" check`);
  return found as { name: string; status: string; detail: string; suggestion: string };
}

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

function clusterRow(overrides: Record<string, unknown> = {}) {
  return {
    connected: true,
    degraded: false,
    nodeId: 'node-a',
    routeVersion: 3,
    hubEpoch: 'epoch-1',
    remoteMembers: 2,
    forwardedMessages: 10,
    receivedMessages: 8,
    forwardErrors: 0,
    receiveDropped: 0,
    ...overrides,
  };
}

test('an old snapshot without the field passes (absent means unconfigured)', () => {
  const report = diagnoseBusHealth(baseInput());
  assert.equal(report.status, 'healthy');
  const result = check(report, 'cluster-bridge-connectivity');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'connectivity healthy: not joined to a cluster hub; bridge health monitoring disabled',
  );
  assert.equal(result.suggestion, 'none');
});

test('connected cluster with bridge monitoring disabled passes with exact detail', () => {
  const report = diagnoseBusHealth(
    baseInput({
      connectivity: {
        cluster: clusterRow(),
        bridgeHealth: { state: 'disabled', consecutiveFailures: 0 },
      },
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'cluster-bridge-connectivity');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'connectivity healthy: cluster node "node-a" connected (2 remote member(s)); bridge health monitoring disabled',
  );
  assert.equal(result.suggestion, 'none');
});

test('degraded cluster warns and degrades the overall report', () => {
  const report = diagnoseBusHealth(
    baseInput({
      connectivity: {
        cluster: clusterRow({
          connected: false,
          degraded: true,
          forwardErrors: 4,
          receiveDropped: 1,
        }),
        bridgeHealth: { state: 'healthy', consecutiveFailures: 0 },
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cluster-bridge-connectivity');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'cluster node "node-a" DEGRADED: hub link dropped after connecting, serving local-only on cached routes (2 remote member(s) last known, 4 forward error(s), 1 receive drop(s) since start)',
  );
  assert.match(result.suggestion, /hub transport/);
  assert.match(result.suggestion, /getStats\(\)\.cluster/);
});

test('a cluster link not yet connected (initial join) passes', () => {
  const report = diagnoseBusHealth(
    baseInput({
      connectivity: {
        cluster: clusterRow({ connected: false, degraded: false, remoteMembers: 0 }),
      },
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'cluster-bridge-connectivity');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'connectivity healthy: cluster node "node-a" not yet connected (initial join, not degraded); bridge health monitoring disabled',
  );
});

test('unhealthy bridge warns with consecutive failures as evidence', () => {
  const report = diagnoseBusHealth(
    baseInput({
      connectivity: {
        bridgeHealth: { state: 'unhealthy', consecutiveFailures: 3 },
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cluster-bridge-connectivity');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'bridge transport UNHEALTHY: outbound mirroring paused (3 consecutive failure(s))',
  );
  assert.match(result.suggestion, /bridge transport/);
  assert.match(result.suggestion, /getStats\(\)\.bridge\.health/);
});

test('both faults warn together with evidence side by side', () => {
  const report = diagnoseBusHealth(
    baseInput({
      connectivity: {
        cluster: clusterRow({ connected: false, degraded: true, forwardErrors: 2 }),
        bridgeHealth: { state: 'unhealthy', consecutiveFailures: 5 },
      },
    }),
  );
  assert.equal(report.status, 'degraded');
  const result = check(report, 'cluster-bridge-connectivity');
  assert.equal(result.status, 'warn');
  assert.equal(
    result.detail,
    'cluster node "node-a" DEGRADED: hub link dropped after connecting, serving local-only on cached routes (2 remote member(s) last known, 2 forward error(s), 0 receive drop(s) since start); bridge transport UNHEALTHY: outbound mirroring paused (5 consecutive failure(s))',
  );
  assert.match(result.suggestion, /getStats\(\)\.cluster/);
  assert.match(result.suggestion, /getStats\(\)\.bridge\.health/);
});

test('healthy bridge with past consecutive failures still passes (live state only)', () => {
  const report = diagnoseBusHealth(
    baseInput({
      connectivity: {
        cluster: clusterRow({ forwardErrors: 7, receiveDropped: 2 }),
        bridgeHealth: { state: 'healthy', consecutiveFailures: 1 },
      },
    }),
  );
  assert.equal(report.status, 'healthy');
  const result = check(report, 'cluster-bridge-connectivity');
  assert.equal(result.status, 'pass');
  assert.equal(
    result.detail,
    'connectivity healthy: cluster node "node-a" connected (2 remote member(s)); bridge transport healthy',
  );
});

test('the check sits after subscriber-delivery-pauses in the fixed order', () => {
  const report = diagnoseBusHealth(baseInput());
  const names = report.checks.map((c) => c.name);
  assert.equal(names.length, 16);
  assert.equal(
    names.indexOf('cluster-bridge-connectivity'),
    names.indexOf('subscriber-delivery-pauses') + 1,
  );
  assert.equal(names.indexOf('durable-log'), names.indexOf('cluster-bridge-connectivity') + 1);
});

test('bus integration: bridge mirror failures warn, probe recovery clears', async () => {
  const transport: BridgeTransport & { calls: number } = {
    name: 'failing',
    calls: 0,
    publish(_envelope: BridgeEnvelope) {
      transport.calls += 1;
      throw new Error('broker down');
    },
  };
  const captured: Array<() => void> = [];
  const bus = new EventBus({
    bridge: {
      transport,
      health: {
        failureThreshold: 1,
        setTimer: (fn) => {
          captured.push(fn);
          return captured.length;
        },
      },
    },
  });
  bus.subscribe('t', () => {});
  assert.equal(check(bus.exportBusHealth(), 'cluster-bridge-connectivity').status, 'pass');

  bus.publish('t', 1);
  assert.equal(bus.getStats().bridge.health.state, 'unhealthy');
  const warned = bus.exportBusHealth();
  assert.equal(warned.status, 'degraded');
  const result = check(warned, 'cluster-bridge-connectivity');
  assert.equal(result.status, 'warn');
  assert.match(result.detail, /bridge transport UNHEALTHY/);

  transport.publish = () => {};
  captured[0]();
  await flush();
  await flush();
  assert.equal(bus.getStats().bridge.health.state, 'healthy');
  assert.equal(check(bus.exportBusHealth(), 'cluster-bridge-connectivity').status, 'pass');
  await bus.close();
});
