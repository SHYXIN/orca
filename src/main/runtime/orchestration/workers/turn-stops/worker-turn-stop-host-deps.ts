import { backgroundWaitReportDeps } from './worker-background-wait-rows'
import {
  ChatWorkerUsageLimitStalls,
  type UsageLimitStallTimers
} from './chat-worker-usage-limit-stall'
import type { WorkerTurnStopReportDeps } from './worker-turn-stop-report'
import type { MailPointerRepointScheduler } from '../../mailbox/notifications/mail-pointer-repoint-scheduler'
import {
  handleLessCoordinatorSessionId,
  structuredMailboxCustody
} from '../../mailbox/routing/structured-session-mail-target'
import { isHostShuttingDown } from '../../../../startup/quit/host-shutdown-state'
import { hasPendingWorkerGone } from '../../db/worker-presence/worker-presence-store'
import { reconsiderWorkerRest } from './worker-presence-report'
import { activeCreatorDispatch } from '../reports/dispatch-report-mailbox'
import { POTENTIALLY_LIVE_REMOTE_ATTACHMENT_STATES } from '../../db/federation/remote-attachment-liveness'
import type { OrchestrationDb } from '../../db/orchestration-db'

/** The report deps this host adds: background waits read from its status rows, and its timers for
 *  held workers' usage-limit stalls. */
export function hostWorkerTurnStopDeps(
  deps: Pick<
    WorkerTurnStopReportDeps,
    'getDb' | 'isWaitingForMail' | 'notify' | 'coordinatorApprovals'
  >,
  retry: MailPointerRepointScheduler
): WorkerTurnStopReportDeps {
  const resolved: WorkerTurnStopReportDeps = {
    ...deps,
    ...backgroundWaitReportDeps(),
    isChatMailbox: (mailbox) => typeof structuredMailboxCustody(mailbox, deps.getDb()) === 'object',
    retryGoneReport: (db, id, uncommitted) => {
      let commit = uncommitted?.commit
      retry.retry(`gone:${id}:${uncommitted?.fence ?? 'recorded'}`, () => {
        if (deps.getDb() !== db || isHostShuttingDown()) {
          return false
        }
        try {
          if (hasGoneReportRecipient(db, id)) {
            if (commit) {
              commit()
              commit = undefined
            } else {
              reconsiderWorkerRest(db, id, resolved)
            }
            if (hasPendingWorkerGone(db, id)) {
              return true
            }
          }
          resolved.usageLimitStall?.release(id)
          return false
        } catch (error) {
          console.warn('[orchestration] retrying a gone worker report failed', id, error)
          return true
        }
      })
    },
    usageLimitStall: usageLimitStallTimers(() => resolved)
  }
  return resolved
}

function hasGoneReportRecipient(db: OrchestrationDb, id: string): boolean {
  const dispatch = db.getDispatchContextById(id)
  if (!dispatch) {
    const attachment = db.getRemoteDispatchAttachment(id)
    return (
      attachment !== undefined &&
      POTENTIALLY_LIVE_REMOTE_ATTACHMENT_STATES.some((state) => state === attachment.state)
    )
  }
  const run = db.getRun(dispatch.run_id)
  if (!run) {
    return false
  }
  if (run.legacy === 1) {
    return Boolean(db.getActiveCoordinatorRun()?.coordinator_handle)
  }
  const peer = db.getPeerRun(run.id)
  return peer
    ? peer.state === 'open'
    : Boolean(
        activeCreatorDispatch(db, dispatch) ||
        run.coordinator_handle ||
        run.coordinator_pane_key ||
        handleLessCoordinatorSessionId(run)
      )
}

function unrefTimer(run: () => unknown, delayMs: number): { cancel: () => void } {
  const timer = setTimeout(run, delayMs)
  timer.unref?.()
  return { cancel: () => clearTimeout(timer) }
}

/** This process's stall timers; `deps` is read once, at the first arm. */
export function usageLimitStallTimers(deps: () => WorkerTurnStopReportDeps): UsageLimitStallTimers {
  const startedAt = Date.now()
  let stalls: ChatWorkerUsageLimitStalls | undefined
  const get = () =>
    (stalls ??= new ChatWorkerUsageLimitStalls({
      ...deps(),
      setTimer: unrefTimer,
      now: Date.now,
      startedAt
    }))
  return {
    arm: (dispatchId) => get().arm(dispatchId),
    reported: (dispatchId, facts) => {
      if (facts?.orcaContinues === true) {
        get().arm(dispatchId)
      }
    },
    release: (dispatchId) => stalls?.release(dispatchId),
    retire: (dispatchId) => stalls?.retire(dispatchId),
    rescanLater: () => get().rescanLater(),
    dispose: () => stalls?.dispose()
  }
}
