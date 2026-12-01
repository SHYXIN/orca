import { createHash } from 'node:crypto'

const FAILED_LEAD_FENCE_PREFIX = 'failed-lead:'

/** Names a lead turn that failed under live children by its end: a restart that remints the process id,
 *  a prompt in between, or the later all-clear is the same failure, under one stable report id. */
export function failedLeadTurnFence(since: number): string {
  return `${FAILED_LEAD_FENCE_PREFIX}${since}`
}

export function isFailedLeadTurnFence(fence: string | null): fence is string {
  return fence?.startsWith(FAILED_LEAD_FENCE_PREFIX) === true
}

function shortHash(parts: unknown[]): string {
  return createHash('sha256').update(JSON.stringify(parts)).digest('hex').slice(0, 24)
}

/** A stable message id: writing the same report twice is a no-op. */
export function stopReportId(dispatchId: string, stopKey: string): string {
  return `msg_stop_${shortHash([dispatchId, stopKey])}`
}

/** One stable id per rest: writing it twice, here or at a Run home, is a no-op. */
export function presenceReportId(dispatchId: string, generation: number): string {
  return `msg_rest_${shortHash([dispatchId, generation])}`
}

/** Approvals open and close on their own, so each keeps one report whatever the worker does meanwhile. */
export function approvalReportId(dispatchId: string, approvalId: string): string {
  return stopReportId(dispatchId, `approval:${approvalId}`)
}
