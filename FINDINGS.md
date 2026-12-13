# Findings — Dispatch Queue

Every test lives in `test/queue.test.mjs`. I committed the tests before the fix (commit "Add failing tests…"), so `git checkout <that commit> && npm test` shows each one failing against the original `queue.mjs`.

## 1. Request IDs collided across workspaces

- **Reproduce:** enqueue `requestId: 'req-1'` in `studio-a`, then the same ID in `studio-b`.
- **Expected:** two separate jobs. **Observed:** the second call returned studio-a's row, so studio-b's message was silently dropped and studio-a's data was handed to studio-b.
- **Change:** `enqueue` now matches on `workspaceId` and `requestId` together.
- **Test:** *the same request ID in two workspaces creates two jobs* expects two different IDs.

## 2. A job due exactly at `now` was skipped

- **Reproduce:** schedule a job at `T` and call `processDue(T)`.
- **Expected:** it publishes. **Observed:** nothing happened, because the filter used `scheduledAt < now`.
- **Change:** `<=`.
- **Test:** *a job scheduled exactly at now is due*.

## 3. Cancelled jobs were published

- **Reproduce:** enqueue a job due in the past, cancel it, then call `processDue`.
- **Expected:** the publisher is never called. **Observed:** the due filter only excluded `sent` and `failed`, so cancelled jobs were published and flipped to `sent`.
- **Change:** only `status === 'queued'` jobs are eligible. The status is checked again before every publish.
- **Test:** *future and cancelled jobs never reach the publisher*. The cancelled job is scheduled before `now`, so bug 2 can't hide this one.

## 4. The daily limit was global, ignored the day, and blocked everyone

- **Reproduce:** with `dailyLimit: 1`, enqueue two jobs for workspace `a` and one for `b`.
- **Expected:** `a1` and `b1` publish and `a2` waits. A new UTC day opens new capacity. **Observed:** the limit counted every `sent` job ever, across all workspaces. Once it was reached, `return` ended the pass for every workspace, permanently.
- **Change:** `quotaUsed(workspaceId, day)` counts sent jobs whose `sentAt` falls on the call's UTC day (`Math.floor(now / 86_400_000)`), plus jobs being published right now that reserved that day. A workspace that is full is skipped and the loop moves on.
- **Tests:** *a full workspace stays queued while other workspaces continue*, *a new UTC day opens new capacity*, *failed attempts consume no quota*.

## 5. A rejection aborted the pass and retries were off by one

- **Reproduce:** make the publisher reject the first job, with a second job due behind it.
- **Expected:** the error is recorded, the job stays queued, and the second job still publishes. A job becomes `failed` on its 3rd rejection. **Observed:** `throw error` rejected `processDue` and skipped the rest of the queue. `attempts > 3` allowed a 4th try, and a later success left the stale `lastError`.
- **Change:** each publish is wrapped in its own try/catch and the loop continues. `recordFailure` sets `lastError` and moves the job back to `queued`, or to `failed` once `attempts >= 3`. A success clears `lastError`. A per-call `triedThisPass` set means a job is tried at most once per call.
- **Tests:** *a rejection does not stop other jobs in the same pass*, *a job fails terminally on its third rejection, one attempt per call*, *a later success clears the old error and counts the attempt*.

## 6. Overlapping `processDue` calls double-published and overspent the limit

- **Reproduce:** start two `processDue(T)` calls while the publisher is still pending.
- **Expected:** each job publishes at most once, and both calls share one daily limit. **Observed:** the job stayed `queued` during `await publish`, so the second call published it again, and both calls counted quota from the same stale number.
- **Change:** a job is claimed synchronously before the first `await`: status `sending`, attempt counted, quota reserved for the call's UTC day. JavaScript runs one task at a time, so no other call can interleave between the check and the claim. The loop picks the next job fresh each time (`nextEligible`) instead of iterating a list built at the start, so it sees claims and quota used by the other call.
- A job that fails is held (`heldByActivePass`) until the call that failed it finishes. After that, another call for the same or a later `now` can retry it (`lastAttemptAt`).
- **Tests:** *overlapping calls publish a job only once*, *overlapping calls share the daily limit*, *an overlapping call does not retry a failure while the failing call is still running*, *a call retries a failure once the earlier call has finished*.

## 7. A job could be cancelled while it was being published

- **Reproduce:** call `cancel(id)` while the publisher is still pending.
- **Expected:** `false`. **Observed:** `true`, and the row later flipped from `cancelled` to `sent`.
- **Change:** this is fixed by the same `sending` status from bug 6. `cancel` only accepts `queued` jobs.
- **Test:** *a job shows as sending while the publisher holds it, and cannot be cancelled*.

## Not covered and tradeoffs

- **Speed:** `nextEligible` rescans and re-sorts every job, and `quotaUsed` recounts, before each publish. That's O(n² log n) per pass. Reading fresh state on every step is what makes overlapping calls safe and easy to reason about, and it's fine for an in-memory exercise. At scale I'd keep a priority queue of queued jobs and a per-workspace, per-day counter.
- **Unknown outcomes:** a vendor timeout where we can't tell whether the message went out is out of scope. Here a rejection is treated as "not sent".
- **Earlier-time calls:** a call with an earlier `now` than a job's last attempt won't retry that job. The requirements only mention the same or a later time, so I chose the conservative reading.
- **Day boundary:** a job that reserved quota on one UTC day and finishes after midnight is counted on the day of the call's `now`, not the wall clock. That matches the requirement that the call's `now` is the sent time.

## Tools

I used Claude Code (Anthropic's AI coding assistant) for most of the hands-on work. It read the starter and the requirements, wrote the tests in `test/queue.test.mjs`, wrote the fix in `queue.mjs` and drafted this file. I set the direction and decided what to ship. No other tools or dependencies were used beyond Node 26's built-in test runner.

How the output was checked:
- **Tests before the fix.** The tests are committed separately from the fix, on top of the untouched starter. Running them against the original code gives 16 of 19 failing. Each failure maps to a bug above, so the tests catch real problems instead of just matching the new code.
- **No hidden assumptions.** One test first passed against the buggy code only because of the `<` vs `<=` bug. I moved its job earlier so it tests cancellation alone.
- **Concurrency checked with controlled timing.** The overlap tests hold the publisher on a promise we resolve by hand, so both calls really are running at the same time when we assert. They don't depend on timers.
- **Full suite after the fix:** 20 of 20 pass on Node 26.
- **Commit history to review:** starter → failing tests → fix → `recordFailure`, so any step can be checked out and rerun.
