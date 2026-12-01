import type { OrchestrationDb } from '../../db/orchestration-db'
import { hasPendingEscalation } from '../../db/messages/pending-escalations'
import { isHostShuttingDown } from '../../../../startup/quit/host-shutdown-state'
import { structuredMailboxEnded } from '../structured-mail/structured-mail-custody'
import { structuredMailboxCustody } from '../routing/structured-session-mail-target'
import {
  offerMailToAnyAgent,
  offerRestoredMailOnlyToRunningAgent,
  restoredMailNeedsRunningAgent
} from '../structured-pointer/restored-mail-admission'
import { getStructuredAgentSessionHost } from '../../../../native-chat/agent-session-wire/host/structured-agent-session-registry'
import type {
  OrchestrationMailboxOwner,
  OrchestrationMailboxTerminal,
  RoutedOrchestrationMailbox
} from '../routing/mailbox-owner'
import type { OrchestrationMailboxPointerDelivery } from '../terminal-pointer/mailbox-pointer-delivery'
import type { OrchestrationMessageWaiter } from '../terminal-pointer/mailbox-pointer-eligibility'
import {
  hasUnfilteredOrchestrationWaiter,
  selectOrchestrationPointerBatch
} from '../terminal-pointer/mailbox-pointer-eligibility'
import type { OrchestrationStructuredMailboxPointerDelivery } from '../structured-pointer/structured-mailbox-pointer-delivery'

type NotificationCoordinatorDependencies<TWaiter extends OrchestrationMessageWaiter> = {
  mailboxOwner: OrchestrationMailboxOwner
  pointerDelivery: OrchestrationMailboxPointerDelivery<TWaiter>
  /** Sibling lane for workers that ARE a structured session; it has no PTY to type into. */
  structuredPointerDelivery?: OrchestrationStructuredMailboxPointerDelivery<TWaiter>
  getDb: () => OrchestrationDb | null
  getTerminalForHandle: (handle: string) => OrchestrationMailboxTerminal | null
  getPaneKeyForHandle: (handle: string) => string | undefined
  getMessageWaiters: (mailboxHandle: string) => ReadonlySet<TWaiter> | undefined
  hasTerminalHandle: (handle: string) => boolean
  deliverForHandle: (handle: string, reservedTypes?: ReadonlySet<string>) => void
  notifyMessageArrived: (handle: string, messageType: string) => void
  retry: (key: string, stillOwed: () => boolean) => void
  /** Waiters resolved together share one wake, so they share the batch the first one takes. */
  resolveMessageWaiters: (waiters: readonly TWaiter[]) => void
}

export class OrchestrationMailboxNotificationCoordinator<
  TWaiter extends OrchestrationMessageWaiter
> {
  constructor(private readonly deps: NotificationCoordinatorDependencies<TWaiter>) {}

  notifyWorkerReport = (handle: string, messageType: string): void => {
    try {
      this.deps.notifyMessageArrived(handle, messageType)
    } catch (error) {
      if (messageType === 'escalation') {
        this.retryEscalation(handle)
      }
      console.warn('[orchestration] waking for a worker report failed', handle, error)
    }
  }

  retryEscalation = (handle: string): void => {
    const db = this.deps.getDb()
    if (!db) {
      return
    }
    this.deps.retry(`escalation:${handle}`, () => {
      if (this.deps.getDb() !== db || isHostShuttingDown()) {
        return false
      }
      try {
        if (!hasPendingEscalation(db, handle) || structuredMailboxEnded(handle, db)) {
          return false
        }
        const custody = structuredMailboxCustody(handle, db)
        const delivery = this.deps.structuredPointerDelivery
        if (custody === 'elsewhere') {
          if (
            this.deps.getMessageWaiters(handle)?.size ||
            this.deps.pointerDelivery.reachesOpenTerminal(handle)
          ) {
            this.notifyMessageArrived(handle, 'escalation')
            return true
          }
          return false
        }
        if (
          typeof custody === 'object' &&
          (delivery?.mailHeld(custody.sessionId) ||
            (restoredMailNeedsRunningAgent(handle) &&
              !getStructuredAgentSessionHost()?.agentRunning(custody.sessionId)))
        ) {
          return false
        }
        if (!delivery?.handingOver(handle)) {
          this.notifyMessageArrived(handle, 'escalation', true)
        }
      } catch (error) {
        console.warn('[orchestration] retrying escalation delivery failed', handle, error)
      }
      return true
    })
  }

  deliverForHandle(
    handle: string,
    reservedTypes?: ReadonlySet<string>,
    retryEscalation = false
  ): void {
    if (!retryEscalation) {
      offerMailToAnyAgent(handle)
    }
    if (
      this.deps.structuredPointerDelivery?.deliverForHandle(
        handle,
        reservedTypes,
        undefined,
        retryEscalation
      )
    ) {
      return
    }
    this.deps.pointerDelivery.deliverForHandle(handle, reservedTypes)
  }

  /** Mail restored across a restart, offered only to a chat whose agent already runs. */
  deliverRestoredForHandle(handle: string): Promise<void> {
    offerRestoredMailOnlyToRunningAgent(handle)
    const delivery = this.deps.structuredPointerDelivery
    if (!delivery) {
      return Promise.resolve()
    }
    return new Promise<void>((resolve) => {
      delivery.deliverForHandle(handle, undefined, resolve)
    })
  }

  deliverForTerminal(terminal: OrchestrationMailboxTerminal): void {
    this.notifyForwarded(this.deps.mailboxOwner.routeForeignDirectMessages(terminal))
    for (const mailboxHandle of this.deps.mailboxOwner.resolveAll(terminal)) {
      this.deps.pointerDelivery.deliver(terminal, { mailboxHandle })
    }
  }

  /** Whether delivery has work for this terminal: a pointer reservation to recover, or unread, undelivered mail no waiter or held batch claims. */
  hasDeliverableMail(terminal: OrchestrationMailboxTerminal): boolean {
    const db = this.deps.getDb()
    return (
      !!db &&
      this.deps.mailboxOwner.resolveAll(terminal).some((mailboxHandle) => {
        const waiters = this.deps.getMessageWaiters(mailboxHandle)
        return (
          // Mirrors deliver(): an unfiltered waiter preempts recovery too.
          !hasUnfilteredOrchestrationWaiter(waiters) &&
          (db.getPendingMailboxPointerMessages(mailboxHandle).length > 0 ||
            selectOrchestrationPointerBatch({
              db,
              mailboxHandle,
              waiters,
              reservedTypes: undefined,
              excludeRunOwnedDirect: mailboxHandle === terminal.handle
            }).messages.length > 0)
        )
      })
    )
  }

  notifyMessageArrived(handle: string, messageType?: string, retryEscalation = false): void {
    const { mailboxHandle, forwarded, directTypes } = this.resolveArrivedMailboxes(handle)
    this.notifyForwarded(forwarded)
    if (!mailboxHandle) {
      return
    }
    const waiters = this.deps.getMessageWaiters(mailboxHandle)
    const arrivedTypes = directTypes ?? (messageType ? [messageType] : undefined)
    const consumers = waiters
      ? [...waiters].filter(
          (waiter) =>
            !arrivedTypes ||
            !waiter.typeFilter ||
            arrivedTypes.some((type) => waiter.typeFilter?.includes(type))
        )
      : []
    if (consumers.length === 0) {
      const reservedTypes = new Set(
        waiters ? [...waiters].flatMap((waiter) => waiter.typeFilter ?? []) : []
      )
      // Let a check awakened in this drain mark its rows read before the push re-reads them.
      queueMicrotask(() => {
        try {
          if (retryEscalation) {
            this.deliverForHandle(mailboxHandle, reservedTypes, true)
          } else {
            this.deps.deliverForHandle(mailboxHandle, reservedTypes)
          }
        } catch (error) {
          if (messageType === 'escalation') {
            this.retryEscalation(mailboxHandle)
          }
          console.warn(
            '[orchestration] delivering mailbox notification failed',
            mailboxHandle,
            error
          )
        }
      })
      return
    }
    this.deps.resolveMessageWaiters(consumers)
  }

  wakeRoutedMessageWaiters(mailboxHandle: string, types: readonly string[]): void {
    const waiters = [...(this.deps.getMessageWaiters(mailboxHandle) ?? [])]
    if (waiters.length === 0 || types.length === 0) {
      return
    }
    // Snapshot ownership before the routed rows wake and remove their waiters.
    queueMicrotask(() => {
      const liveWaiters = this.deps.getMessageWaiters(mailboxHandle)
      this.deps.resolveMessageWaiters(
        waiters.filter(
          (waiter) =>
            liveWaiters?.has(waiter) &&
            (!waiter.typeFilter || types.some((type) => waiter.typeFilter?.includes(type)))
        )
      )
    })
  }

  retirePty(ptyId: string): void {
    this.deps.pointerDelivery.retirePty(ptyId)
    this.forgetReleasedPointerPty(ptyId)
  }

  /** Also called when PTY records are pruned without an exit callback. */
  forgetReleasedPointerPty(ptyId: string): void {
    try {
      this.deps.getDb()?.forgetReleasedPointerPty(ptyId)
    } catch {
      // Runtime teardown can close the DB before the last PTY exit is handled.
    }
  }

  private resolveArrivedMailboxes(handle: string): {
    mailboxHandle: string | null
    forwarded: RoutedOrchestrationMailbox[]
    directTypes?: string[]
  } {
    if (handle.startsWith('run:') || handle.startsWith('dispatch:')) {
      return { mailboxHandle: handle, forwarded: [] }
    }
    if (!this.deps.getDb()) {
      return { mailboxHandle: handle, forwarded: [] }
    }
    if (!this.deps.hasTerminalHandle(handle)) {
      return this.resolveDetachedMailbox(handle)
    }
    const terminal = this.deps.getTerminalForHandle(handle)
    if (!terminal) {
      return this.resolveDetachedMailbox(handle)
    }
    return {
      mailboxHandle: this.deps.mailboxOwner.resolve(terminal, handle, {
        requireRequestedMail: true
      }),
      forwarded: this.deps.mailboxOwner.routeForeignDirectMessages(terminal)
    }
  }

  private resolveDetachedMailbox(handle: string): {
    mailboxHandle: string | null
    forwarded: RoutedOrchestrationMailbox[]
    directTypes?: string[]
  } {
    const routed = this.deps.mailboxOwner.routeDetachedDirectMessages(
      handle,
      this.deps.getPaneKeyForHandle(handle)
    )
    const directTypes = routed.hasMore
      ? []
      : (this.deps.getDb()?.getUnreadDirectMessageTypes(handle) ?? [])
    return {
      mailboxHandle: directTypes.length > 0 ? handle : null,
      forwarded: routed.mailboxes,
      directTypes
    }
  }

  private notifyForwarded(forwarded: readonly RoutedOrchestrationMailbox[]): void {
    for (const routed of forwarded) {
      for (const messageType of routed.types) {
        this.deps.notifyMessageArrived(routed.mailboxHandle, messageType)
      }
    }
  }
}
