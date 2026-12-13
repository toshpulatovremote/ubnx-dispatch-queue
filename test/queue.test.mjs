import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

const T0 = Date.UTC(2027, 0, 5, 10);
const MIN = 60_000;

function job(overrides = {}) {
  return {
    workspaceId: 'studio-a',
    requestId: 'req-1',
    destination: 'sample-channel',
    scheduledAt: T0,
    ...overrides,
  };
}

function deferred() {
  let resolve, reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

// ── Idempotency ──────────────────────────────────────────────

test('the same request ID in two workspaces creates two jobs', () => {
  const queue = createQueue({ dailyLimit: 5, publish: async () => {} });
  const a = queue.enqueue(job({ workspaceId: 'studio-a' }));
  const b = queue.enqueue(job({ workspaceId: 'studio-b' }));
  assert.notEqual(a.id, b.id);
  assert.equal(queue.list().length, 2);
});

test('a replay returns the original row, even after it was sent', async () => {
  const queue = createQueue({ dailyLimit: 5, publish: async () => {} });
  const first = queue.enqueue(job());
  await queue.processDue(T0);
  const replay = queue.enqueue(job({ destination: 'other-channel', scheduledAt: T0 + 60 * MIN }));
  assert.equal(replay.id, first.id);
  assert.equal(replay.status, 'sent');
  assert.equal(replay.destination, 'sample-channel');
  assert.equal(replay.scheduledAt, T0);
  assert.equal(queue.list().length, 1);
});

test('a replay of a cancelled request stays cancelled', () => {
  const queue = createQueue({ dailyLimit: 5, publish: async () => {} });
  const first = queue.enqueue(job());
  queue.cancel(first.id);
  const replay = queue.enqueue(job());
  assert.equal(replay.id, first.id);
  assert.equal(replay.status, 'cancelled');
});

// ── Due time, ordering, cancellation ─────────────────────────

test('a job scheduled exactly at now is due', async () => {
  const published = [];
  const queue = createQueue({ dailyLimit: 5, publish: async j => published.push(j.id) });
  const a = queue.enqueue(job());
  await queue.processDue(T0);
  assert.deepEqual(published, [a.id]);
});

test('future and cancelled jobs never reach the publisher', async () => {
  const published = [];
  const queue = createQueue({ dailyLimit: 5, publish: async j => published.push(j.requestId) });
  queue.enqueue(job({ requestId: 'future', scheduledAt: T0 + MIN }));
  // Scheduled before now so the strict `<` bug cannot hide the cancelled check.
  const cancelled = queue.enqueue(job({ requestId: 'cancelled', scheduledAt: T0 - MIN }));
  assert.equal(queue.cancel(cancelled.id), true);
  await queue.processDue(T0);
  assert.deepEqual(published, []);
});

test('jobs publish by scheduled time, then by enqueue order', async () => {
  const published = [];
  const queue = createQueue({ dailyLimit: 5, publish: async j => published.push(j.requestId) });
  queue.enqueue(job({ requestId: 'late', scheduledAt: T0 }));
  queue.enqueue(job({ requestId: 'early', scheduledAt: T0 - MIN }));
  queue.enqueue(job({ requestId: 'late-2', scheduledAt: T0 }));
  await queue.processDue(T0);
  assert.deepEqual(published, ['early', 'late', 'late-2']);
});

// ── Daily limit ──────────────────────────────────────────────

test('a full workspace stays queued while other workspaces continue', async () => {
  const published = [];
  const queue = createQueue({ dailyLimit: 1, publish: async j => published.push(j.requestId) });
  queue.enqueue(job({ workspaceId: 'a', requestId: 'a1' }));
  queue.enqueue(job({ workspaceId: 'a', requestId: 'a2' }));
  queue.enqueue(job({ workspaceId: 'b', requestId: 'b1' }));
  await queue.processDue(T0);
  assert.deepEqual(published, ['a1', 'b1']);
  assert.equal(queue.list().find(j => j.requestId === 'a2').status, 'queued');
});

test('a new UTC day opens new capacity', async () => {
  const published = [];
  const queue = createQueue({ dailyLimit: 1, publish: async j => published.push(j.requestId) });
  queue.enqueue(job({ requestId: 'r1' }));
  queue.enqueue(job({ requestId: 'r2' }));
  await queue.processDue(T0);
  await queue.processDue(T0 + 60 * MIN); // same UTC day
  assert.deepEqual(published, ['r1']);
  await queue.processDue(Date.UTC(2027, 0, 6, 0)); // next UTC midnight
  assert.deepEqual(published, ['r1', 'r2']);
});

test('failed attempts consume no quota', async () => {
  let failNext = true;
  const published = [];
  const queue = createQueue({
    dailyLimit: 1,
    publish: async j => {
      if (failNext) { failNext = false; throw new Error('vendor down'); }
      published.push(j.requestId);
    },
  });
  queue.enqueue(job({ requestId: 'r1' }));
  queue.enqueue(job({ requestId: 'r2' }));
  await queue.processDue(T0); // r1 fails, r2 sends
  assert.deepEqual(published, ['r2']);
});

// ── Failures and retries ─────────────────────────────────────

test('a rejection does not stop other jobs in the same pass', async () => {
  const published = [];
  const queue = createQueue({
    dailyLimit: 5,
    publish: async j => {
      if (j.requestId === 'bad') throw new Error('vendor down');
      published.push(j.requestId);
    },
  });
  queue.enqueue(job({ requestId: 'bad' }));
  queue.enqueue(job({ requestId: 'good' }));
  await queue.processDue(T0);
  assert.deepEqual(published, ['good']);
  const bad = queue.list().find(j => j.requestId === 'bad');
  assert.equal(bad.status, 'queued');
  assert.equal(bad.attempts, 1);
  assert.equal(bad.lastError, 'vendor down');
});

test('a job fails terminally on its third rejection, one attempt per call', async () => {
  let calls = 0;
  const queue = createQueue({
    dailyLimit: 5,
    publish: async () => { calls += 1; throw new Error(`fail ${calls}`); },
  });
  queue.enqueue(job());
  await queue.processDue(T0);
  assert.equal(calls, 1, 'tried at most once per processing call');
  assert.equal(queue.list()[0].status, 'queued');
  await queue.processDue(T0);
  assert.equal(queue.list()[0].status, 'queued');
  await queue.processDue(T0);
  const [row] = queue.list();
  assert.equal(row.status, 'failed');
  assert.equal(row.attempts, 3);
  assert.equal(row.lastError, 'fail 3');
  await queue.processDue(T0);
  assert.equal(calls, 3, 'a failed job is never retried');
});

test('a later success clears the old error and counts the attempt', async () => {
  let failNext = true;
  const queue = createQueue({
    dailyLimit: 5,
    publish: async () => { if (failNext) { failNext = false; throw new Error('blip'); } },
  });
  queue.enqueue(job());
  await queue.processDue(T0);
  await queue.processDue(T0 + MIN);
  const [row] = queue.list();
  assert.equal(row.status, 'sent');
  assert.equal(row.lastError, null);
  assert.equal(row.attempts, 2);
  assert.equal(row.sentAt, T0 + MIN);
});

// ── Concurrency ──────────────────────────────────────────────

test('overlapping calls publish a job only once', async () => {
  const gate = deferred();
  const published = [];
  const queue = createQueue({
    dailyLimit: 5,
    publish: async j => { published.push(j.id); await gate.promise; },
  });
  queue.enqueue(job());
  const p1 = queue.processDue(T0);
  const p2 = queue.processDue(T0);
  gate.resolve();
  await Promise.all([p1, p2]);
  assert.equal(published.length, 1);
});

test('overlapping calls share the daily limit', async () => {
  const gate = deferred();
  const published = [];
  const queue = createQueue({
    dailyLimit: 1,
    publish: async j => { published.push(j.requestId); await gate.promise; },
  });
  queue.enqueue(job({ requestId: 'r1' }));
  queue.enqueue(job({ requestId: 'r2' }));
  const p1 = queue.processDue(T0);
  const p2 = queue.processDue(T0);
  gate.resolve();
  await Promise.all([p1, p2]);
  assert.deepEqual(published, ['r1']);
});

test('a job shows as sending while the publisher holds it, and cannot be cancelled', async () => {
  const gate = deferred();
  const queue = createQueue({ dailyLimit: 5, publish: () => gate.promise });
  const a = queue.enqueue(job());
  const pass = queue.processDue(T0);
  assert.equal(queue.list()[0].status, 'sending');
  assert.equal(queue.cancel(a.id), false);
  gate.resolve();
  await pass;
  assert.equal(queue.list()[0].status, 'sent');
});

test('a call retries a failure once the earlier call has finished', async () => {
  let calls = 0;
  const queue = createQueue({
    dailyLimit: 5,
    publish: async () => { calls += 1; if (calls === 1) throw new Error('blip'); },
  });
  queue.enqueue(job());
  await queue.processDue(T0);
  await queue.processDue(T0);
  assert.equal(queue.list()[0].status, 'sent');
});

test('an overlapping call does not retry a failure while the failing call is still running', async () => {
  const slow = deferred();
  const attempts = [];
  const queue = createQueue({
    dailyLimit: 5,
    publish: async j => {
      attempts.push(j.requestId);
      if (j.requestId === 'flaky') throw new Error('blip');
      await slow.promise; // keeps the first call running after 'flaky' failed
    },
  });
  queue.enqueue(job({ requestId: 'flaky', scheduledAt: T0 - MIN }));
  queue.enqueue(job({ requestId: 'slow' }));
  const p1 = queue.processDue(T0); // fails 'flaky', then waits on 'slow'
  await new Promise(r => setImmediate(r));
  await queue.processDue(T0); // overlaps p1: must leave 'flaky' alone
  assert.deepEqual(attempts, ['flaky', 'slow']);
  slow.resolve();
  await p1;
  await queue.processDue(T0); // p1 finished: retry is now allowed
  assert.deepEqual(attempts, ['flaky', 'slow', 'flaky']);
});

// ── Snapshots ────────────────────────────────────────────────

test('list() and enqueue() return detached snapshots', () => {
  const queue = createQueue({ dailyLimit: 5, publish: async () => {} });
  const returned = queue.enqueue(job());
  returned.status = 'sent';
  queue.list()[0].status = 'sent';
  assert.equal(queue.list()[0].status, 'queued');
});

test('the publisher receives a copy it cannot use to change the job', async () => {
  const queue = createQueue({
    dailyLimit: 5,
    publish: async j => { j.status = 'cancelled'; j.attempts = 99; },
  });
  queue.enqueue(job());
  await queue.processDue(T0);
  const [row] = queue.list();
  assert.equal(row.status, 'sent');
  assert.equal(row.attempts, 1);
});
