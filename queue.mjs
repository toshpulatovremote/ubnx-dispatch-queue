const MAX_ATTEMPTS = 3;
const DAY_MS = 24 * 60 * 60 * 1000;

// Epoch milliseconds are UTC, so whole days since the epoch are UTC calendar days.
const utcDay = time => Math.floor(time / DAY_MS);

export function createQueue({ dailyLimit, publish }) {
  const jobs = [];
  let nextId = 1;

  // Internal bookkeeping, kept off the job rows so snapshots only expose public fields.
  const reservedDay = new Map();   // job id -> UTC day of quota held while 'sending'
  const lastAttemptAt = new Map(); // job id -> `now` of the call that last tried it
  const heldByActivePass = new Set(); // job ids that failed in a pass that is still running

  const snapshot = job => ({ ...job });

  function enqueue({ workspaceId, requestId, destination, scheduledAt }) {
    const existing = jobs.find(job => job.workspaceId === workspaceId && job.requestId === requestId);
    if (existing) return snapshot(existing);

    const job = {
      id: String(nextId++),
      workspaceId,
      requestId,
      destination,
      scheduledAt,
      status: 'queued',
      attempts: 0,
      sentAt: null,
      lastError: null,
    };
    jobs.push(job);
    return snapshot(job);
  }

  function cancel(id) {
    const job = jobs.find(row => row.id === id);
    if (job?.status !== 'queued') return false;
    job.status = 'cancelled';
    return true;
  }

  function list() {
    return jobs.map(snapshot);
  }

  // Sent jobs count on the day they were sent; in-flight jobs count on the day they reserved.
  function quotaUsed(workspaceId, day) {
    return jobs.filter(job => job.workspaceId === workspaceId && (
      (job.status === 'sent' && utcDay(job.sentAt) === day) ||
      (job.status === 'sending' && reservedDay.get(job.id) === day)
    )).length;
  }

  function isEligible(job, now, triedThisPass) {
    return job.status === 'queued'
      && job.scheduledAt <= now
      && !triedThisPass.has(job.id)
      && !heldByActivePass.has(job.id)
      && now >= (lastAttemptAt.get(job.id) ?? -Infinity)
      && quotaUsed(job.workspaceId, utcDay(now)) < dailyLimit;
  }

  // Re-read the queue before every publish: another overlapping call may have
  // claimed a job, used quota or released a failure while this one was awaiting.
  function nextEligible(now, triedThisPass) {
    return jobs
      .filter(job => isEligible(job, now, triedThisPass))
      .sort((a, b) => a.scheduledAt - b.scheduledAt || Number(a.id) - Number(b.id))[0];
  }

  function recordFailure(job, error) {
    // TODO(you): record the rejection on `job`.
    // `job.attempts` has already been incremented for this try.
    // Requirements: keep the error message in `job.lastError`; the job goes back
    // to 'queued' until its third failed attempt, then becomes 'failed' for good.
  }

  async function processDue(now) {
    const day = utcDay(now);
    const triedThisPass = new Set();
    const failedThisPass = [];

    try {
      for (let job = nextEligible(now, triedThisPass); job; job = nextEligible(now, triedThisPass)) {
        // Claim the job synchronously, before the first await, so no other call
        // can pick it, cancel it or spend the same quota.
        triedThisPass.add(job.id);
        job.status = 'sending';
        job.attempts += 1;
        reservedDay.set(job.id, day);
        lastAttemptAt.set(job.id, now);

        try {
          await publish(snapshot(job));
          job.status = 'sent';
          job.sentAt = now;
          job.lastError = null;
        } catch (error) {
          recordFailure(job, error);
          if (job.status === 'queued') {
            heldByActivePass.add(job.id);
            failedThisPass.push(job.id);
          }
        } finally {
          reservedDay.delete(job.id);
        }
      }
    } finally {
      // Once this pass finishes, other calls may retry what it failed.
      for (const id of failedThisPass) heldByActivePass.delete(id);
    }
  }

  return { enqueue, cancel, list, processDue };
}
