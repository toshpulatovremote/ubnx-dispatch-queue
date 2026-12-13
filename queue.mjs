const MAX_ATTEMPTS = 3;

export function createQueue({ dailyLimit, publish }) {
  const jobs = [];
  let nextId = 1;

  function enqueue({ workspaceId, requestId, destination, scheduledAt }) {
    const existing = jobs.find(job => job.requestId === requestId);
    if (existing) return { ...existing };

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
    return { ...job };
  }

  function cancel(id) {
    const job = jobs.find(row => row.id === id);
    if (job?.status !== 'queued') return false;
    job.status = 'cancelled';
    return true;
  }

  function list() {
    return jobs.map(job => ({ ...job }));
  }

  async function processDue(now) {
    const due = jobs
      .filter(job => job.status !== 'sent' && job.status !== 'failed' && job.scheduledAt < now)
      .sort((a, b) => a.scheduledAt - b.scheduledAt || Number(a.id) - Number(b.id));

    let sent = jobs.filter(job => job.status === 'sent').length;
    for (const job of due) {
      if (sent >= dailyLimit) return;

      job.attempts += 1;
      try {
        await publish({ ...job });
        job.status = 'sent';
        job.sentAt = now;
        sent += 1;
      } catch (error) {
        job.lastError = error instanceof Error ? error.message : String(error);
        if (job.attempts > MAX_ATTEMPTS) job.status = 'failed';
        throw error;
      }
    }
  }

  return { enqueue, cancel, list, processDue };
}
