/**
 * Shared admission decision worker (EB-591 flake fix).
 *
 * The admission webhook used to spawn a fresh worker thread per
 * publish — and the spawn itself counted against the decision timeout.
 * Under load, isolate startup alone (~300ms p50) could exceed a 250ms
 * timeout before the request was even sent, so the stub never saw the
 * request and `admission-webhook-enable` failed its header assertion
 * (`lines.length` 0 !== 1) in 15 of 31 full-suite rounds. The fix is
 * one shared worker per process, warmed when the hook is enabled, so
 * the whole timeout budget is the response budget.
 *
 * NOTE: The webhook server MUST run in a separate process. The
 * admission check blocks the main thread via `Atomics.wait` (the
 * publish pipeline is synchronous), which would also block an
 * in-process HTTP server's event loop.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventBus } from '../src/bus.ts';
import { closeAdmissionWebhookWorker } from '../src/admission-webhook.ts';

/**
 * Starts a webhook stub in a separate process; `responseJson` is the
 * JSON string the stub returns for every request. Returns the child
 * process and the URL. The stub prints "READY <port>" to stdout when
 * listening. When `headersLogPath` is given, every request's headers
 * are appended to that file as one JSON object per line.
 */
async function startWebhook(
  responseJson: string,
  opts?: { status?: number; delayMs?: number; headersLogPath?: string },
): Promise<{ proc: ChildProcess; url: string }> {
  const status = opts?.status ?? 200;
  const delayMs = opts?.delayMs ?? 0;
  const logPath = opts?.headersLogPath;
  const script = `
const http = require('node:http');
const fs = require('node:fs');
const logPath = ${JSON.stringify(logPath ?? null)};
const server = http.createServer((req, res) => {
  let data = '';
  req.on('data', (c) => { data += c; });
  req.on('end', () => {
    if (logPath) fs.appendFileSync(logPath, JSON.stringify(req.headers) + '\\n');
    const send = () => {
      res.writeHead(${status}, { 'content-type': 'application/json' });
      res.end(${JSON.stringify(responseJson)});
    };
    if (${delayMs} > 0) setTimeout(send, ${delayMs});
    else send();
  });
});
server.listen(0, '127.0.0.1', () => {
  console.log('READY ' + server.address().port);
});
`;
  const dir = mkdtempSync(join(tmpdir(), 'webhook-stub-'));
  const scriptPath = join(dir, 'stub.cjs');
  writeFileSync(scriptPath, script);
  const proc = spawn(process.execPath, [scriptPath], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const url = await new Promise<string>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('stub did not start')), 10000);
    proc.stdout!.on('data', (chunk: Buffer) => {
      const text = chunk.toString();
      const m = text.match(/READY (\d+)/);
      if (m) {
        clearTimeout(timer);
        resolve(`http://127.0.0.1:${m[1]}/admit`);
      }
    });
    proc.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
  });
  return { proc, url };
}

async function stopWebhook(proc: ChildProcess): Promise<void> {
  proc.kill('SIGTERM');
  await new Promise<void>((resolve) => {
    const timer = setTimeout(resolve, 2000);
    proc.on('exit', () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

const loggedHeaders = (logPath: string): Array<Record<string, string>> =>
  readFileSync(logPath, 'utf8')
    .split('\n')
    .filter((l) => l.trim() !== '')
    .map((l) => JSON.parse(l) as Record<string, string>);

test('the first publish after a live enable reaches the stub within a 250ms timeout', async (t) => {
  // The EB-591 regression: with a fresh worker per publish, isolate
  // startup alone could exceed 250ms, so the first decision timed out
  // before the request was sent and the stub logged nothing. Repeat
  // across fresh buses so one lucky fast spawn cannot hide it.
  for (let i = 0; i < 5; i++) {
    const dir = mkdtempSync(join(tmpdir(), 'webhook-worker-first-'));
    const logPath = join(dir, 'headers.jsonl');
    writeFileSync(logPath, '');
    const { proc, url } = await startWebhook(JSON.stringify({ allowed: true }), {
      headersLogPath: logPath,
    });
    t.after(() => stopWebhook(proc));
    const bus = new EventBus();
    t.after(() => bus.close());
    bus.subscribe('orders.**', () => {});

    bus.setAdmissionWebhook({
      url,
      timeoutMs: 250,
      failureMode: 'fail-open',
      headers: { 'x-test-a': 'one' },
    });
    assert.equal(bus.publish('orders.created', { id: i }), 1);
    const lines = loggedHeaders(logPath);
    assert.equal(lines.length, 1, `iteration ${i}: stub saw no request`);
    assert.equal(lines[0]['x-test-a'], 'one');
  }
});

test('twenty rapid publishes all reach the stub: no per-call spawn cost', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'webhook-worker-many-'));
  const logPath = join(dir, 'headers.jsonl');
  writeFileSync(logPath, '');
  const { proc, url } = await startWebhook(JSON.stringify({ allowed: true }), {
    headersLogPath: logPath,
  });
  t.after(() => stopWebhook(proc));
  const bus = new EventBus();
  t.after(() => bus.close());
  bus.subscribe('orders.**', () => {});

  bus.setAdmissionWebhook({ url, timeoutMs: 250, failureMode: 'fail-open' });
  for (let i = 0; i < 20; i++) {
    assert.equal(bus.publish('orders.created', { id: i }), 1);
  }
  assert.equal(loggedHeaders(logPath).length, 20);
});

test('a timed-out call does not kill the worker: the next decision still reaches the endpoint', async (t) => {
  const slow = await startWebhook(JSON.stringify({ allowed: true }), { delayMs: 400 });
  t.after(() => stopWebhook(slow.proc));
  const dir = mkdtempSync(join(tmpdir(), 'webhook-worker-timeout-'));
  const logPath = join(dir, 'headers.jsonl');
  writeFileSync(logPath, '');
  const fast = await startWebhook(JSON.stringify({ allowed: true }), {
    headersLogPath: logPath,
  });
  t.after(() => stopWebhook(fast.proc));
  const bus = new EventBus();
  t.after(() => bus.close());
  bus.subscribe('orders.**', () => {});

  bus.setAdmissionWebhook({ url: slow.url, timeoutMs: 100, failureMode: 'fail-closed' });
  assert.equal(bus.publish('orders.created', { id: 1 }), 0);
  assert.equal(bus.getStats().webhookErrorMessages, 1);
  // The shared worker survives the timeout (it is never terminated):
  // repointing to the fast stub admits the very next publish.
  bus.setAdmissionWebhookUrl(fast.url);
  assert.equal(bus.publish('orders.created', { id: 2 }), 1);
  assert.equal(loggedHeaders(logPath).length, 1);
});

test('closing the shared worker recreates it lazily: the next decision still works', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'webhook-worker-close-'));
  const logPath = join(dir, 'headers.jsonl');
  writeFileSync(logPath, '');
  const { proc, url } = await startWebhook(JSON.stringify({ allowed: true }), {
    headersLogPath: logPath,
  });
  t.after(() => stopWebhook(proc));
  const bus = new EventBus();
  t.after(() => bus.close());
  bus.subscribe('orders.**', () => {});

  bus.setAdmissionWebhook({ url });
  assert.equal(bus.publish('orders.created', { id: 1 }), 1);
  assert.equal(loggedHeaders(logPath).length, 1);
  closeAdmissionWebhookWorker();
  assert.equal(bus.publish('orders.created', { id: 2 }), 1);
  assert.equal(loggedHeaders(logPath).length, 2);
});

test('two buses share one worker: both decisions reach their stubs', async (t) => {
  const dirA = mkdtempSync(join(tmpdir(), 'webhook-worker-a-'));
  const logA = join(dirA, 'headers.jsonl');
  writeFileSync(logA, '');
  const stubA = await startWebhook(JSON.stringify({ allowed: true }), {
    headersLogPath: logA,
  });
  t.after(() => stopWebhook(stubA.proc));
  const dirB = mkdtempSync(join(tmpdir(), 'webhook-worker-b-'));
  const logB = join(dirB, 'headers.jsonl');
  writeFileSync(logB, '');
  const stubB = await startWebhook(JSON.stringify({ allowed: false }), {
    headersLogPath: logB,
  });
  t.after(() => stopWebhook(stubB.proc));
  const busA = new EventBus();
  t.after(() => busA.close());
  busA.subscribe('orders.**', () => {});
  const busB = new EventBus();
  t.after(() => busB.close());
  busB.subscribe('orders.**', () => {});

  busA.setAdmissionWebhook({ url: stubA.url, timeoutMs: 250, failureMode: 'fail-open' });
  busB.setAdmissionWebhook({ url: stubB.url, timeoutMs: 250, failureMode: 'fail-open' });
  assert.equal(busA.publish('orders.created', { id: 1 }), 1);
  // The deny stub sheds busB's publish — but it still saw the request.
  assert.equal(busB.publish('orders.created', { id: 1 }), 0);
  assert.equal(busB.getStats().webhookDeniedMessages, 1);
  assert.equal(loggedHeaders(logA).length, 1);
  assert.equal(loggedHeaders(logB).length, 1);
});
