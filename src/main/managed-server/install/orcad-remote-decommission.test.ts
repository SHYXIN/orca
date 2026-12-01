import { describe, expect, it, vi } from 'vitest'
import type { OrcadActivationRecord } from '../activation/orcad-activation-record'
import type { OrcadDecommissionTransaction } from '../lifecycle/orcad-decommission-transaction'

const { writtenTransactions, settleStop } = vi.hoisted(() => ({
  writtenTransactions: [] as OrcadDecommissionTransaction[],
  settleStop: vi.fn(async () => ({ state: 'exited' as const, retirement: 'live' as const }))
}))

let currentTimeMs = 0

vi.mock('../activation/orcad-activation-lock', () => ({
  withOrcadActivationLock: async <T>(
    _options: unknown,
    run: (control: { retainOnError: () => void; retain: () => void; recovered: () => void }) => Promise<T>
  ) => run({ retainOnError: () => {}, retain: () => {}, recovered: () => {} })
}))

vi.mock('../activation/orcad-activation-record-store', () => ({
  readOrcadActivationRecord: async (options: { record: OrcadActivationRecord }) => options.record,
  writeOrcadActivationRecord: vi.fn(async () => {})
}))

vi.mock('../activation/orcad-activation-transaction-store', () => ({
  writeOrcadActivationTransaction: vi.fn(
    async (_options: unknown, transaction: OrcadDecommissionTransaction) => {
      // Simulate a 29s SSH write for the first two writes (prepared + stop-dispatched).
      if (writtenTransactions.length < 2) {
        currentTimeMs += 29_000
      }
      writtenTransactions.push(transaction)
    }
  )
}))

vi.mock('../lifecycle/orcad-managed-remote-stop', () => ({
  readRemoteOrcadManagedStopTarget: async () => ({
    state: 'ready' as const,
    context: {
      version: '1.0.0-test',
      pid: 4242,
      processStartedAt: '2026-12-01T00:00:00.000Z',
      daemonLaunchNonce: 'nonce-1',
      stopRequestPath: '/tmp/stop-request.json',
      retirementRecordPath: '/tmp/retirement.json'
    }
  })
}))

vi.mock('../lifecycle/orcad-decommission-stop', () => ({
  settleOrcadDecommissionStop: settleStop
}))

import { decommissionRemoteOrcad } from './orcad-remote-decommission'

describe('decommissionRemoteOrcad fenced stop expiry', () => {
  it('refuses stop dispatch and restores prepared journal when the admission fence expires during the stop-dispatched journal write', async () => {
    writtenTransactions.length = 0
    settleStop.mockClear()
    currentTimeMs = 0

    const record: OrcadActivationRecord = {
      schemaVersion: 1,
      active: '1.0.0-test',
      previous: null,
      updatedAt: '2026-12-01T00:00:00.000Z'
    }
    const releaseIncumbentAdmission = vi.fn(async () => {})
    const recountCensus = vi.fn(async () => {
      // Recount takes 15s; prepared write takes 29s (44s <= 45s stopBy); stop-dispatched write takes 29s (73s > 45s).
      currentTimeMs += 15_000
      return { liveSessions: 0, liveRelays: 0, countedAt: new Date(currentTimeMs).toISOString() }
    })

    const result = await decommissionRemoteOrcad({
      conn: {} as never,
      host: { id: 'h-1', label: 'test', sshHost: 'test', platform: 'linux' } as never,
      remoteHome: '/home/test',
      userDataDir: '/home/test/.orca',
      record,
      census: { liveSessions: 0, liveRelays: 0, countedAt: '2026-12-01T00:00:00.000Z' },
      fencedCensus: { recountCensus, releaseIncumbentAdmission },
      now: () => new Date(currentTimeMs)
    })

    expect(result).toMatchObject({
      outcome: 'refused',
      verdict: 'unverifiable',
      code: 'orcad_decommission_stop_withdrawn'
    })
    expect(settleStop).not.toHaveBeenCalled()
    expect(releaseIncumbentAdmission).toHaveBeenCalledTimes(1)
    expect(writtenTransactions.map((tx) => tx.phase)).toEqual([
      'prepared',
      'stop-dispatched',
      'prepared'
    ])
  })
})
