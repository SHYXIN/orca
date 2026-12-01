import type { OrchestrationDb } from '../../db/orchestration-db'
import { runLifecycleWriteTransaction } from '../../db/lifecycle-write-transaction-runner'
import {
  readWorkerPresence,
  type WorkerPresenceRow
} from '../../db/worker-presence/worker-presence-store'
import type { WorkerObservation } from './worker-presence-report'
import {
  workerTurnStopDispatchId,
  type WorkerTurnStop,
  type WorkerTurnStopDispatch,
  type WorkerTurnStopReportDeps
} from './worker-turn-stop-report'

type Gone = Extract<WorkerObservation, { presence: 'gone' }>

export function observeWorkerGone(
  db: OrchestrationDb,
  target: WorkerTurnStopDispatch,
  observation: Gone,
  deps: WorkerTurnStopReportDeps,
  report: (
    current: WorkerPresenceRow | null,
    fence: string | null,
    settled: WorkerTurnStop['settled'],
    deps: WorkerTurnStopReportDeps
  ) => boolean
): boolean {
  const id = workerTurnStopDispatchId(target)
  let observed: { generation: number | undefined } | undefined
  const commit = () => {
    const current = readWorkerPresence(db, id)
    if (observed && observed.generation !== current?.generation) {
      return false
    }
    observed ??= { generation: current?.generation }
    const open =
      target.kind === 'remote' ||
      ['pending', 'dispatched'].includes(db.getDispatchContextById(id)?.status ?? '')
    const fence = current?.presence === 'gone' && !open ? current.fence : observation.fence
    const woken: [string, string][] = []
    const stored = runLifecycleWriteTransaction(db.db, 'observe_worker_gone', () =>
      report(current, fence, observation.settle?.(), {
        ...deps,
        notify: (handle, type) => woken.push([handle, type])
      })
    )
    if (stored && target.kind === 'local') {
      deps.usageLimitStall?.release(id)
    }
    for (const [handle, type] of woken) {
      try {
        deps.notify(handle, type)
      } catch (error) {
        console.warn('[orchestration] waking for a gone worker failed', id, error)
      }
    }
    return stored
  }
  try {
    const stored = commit()
    if (!stored) {
      deps.retryGoneReport?.(db, id)
    }
    return stored
  } catch (error) {
    // A rolled-back transaction may have left no presence row to reconsider.
    deps.retryGoneReport?.(db, id, { fence: observation.fence, commit })
    console.warn('[orchestration] recording a gone worker failed', id, error)
    return false
  }
}
