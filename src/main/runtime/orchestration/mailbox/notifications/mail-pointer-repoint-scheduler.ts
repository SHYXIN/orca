import { federationRelayRetryDelayMs } from '../../federation/relay/federation-relay-scheduler'

const MAIL_POINTER_REPOINT_DELAY_MS = 2_000

export class MailPointerRepointScheduler {
  private readonly timersByHandle = new Map<string, ReturnType<typeof setTimeout>>()

  constructor(private readonly repoint: (handle: string) => void) {}

  schedule(handle: string): void {
    this.scheduleOnce(
      `repoint:${handle}`,
      () => this.repoint(handle),
      MAIL_POINTER_REPOINT_DELAY_MS
    )
  }

  /** A durable obligation can outlast any number of failed attempts. */
  retry(key: string, stillOwed: () => boolean, failures = 0): void {
    this.scheduleOnce(
      `retry:${key}`,
      () => {
        if (stillOwed()) {
          this.retry(key, stillOwed, failures + 1)
        }
      },
      federationRelayRetryDelayMs(failures)
    )
  }

  private scheduleOnce(key: string, run: () => void, delayMs: number): void {
    if (this.timersByHandle.has(key)) {
      return
    }
    const timer = setTimeout(() => {
      if (this.timersByHandle.get(key) !== timer) {
        return
      }
      this.timersByHandle.delete(key)
      run()
    }, delayMs)
    timer.unref?.()
    this.timersByHandle.set(key, timer)
  }

  /** Handles still awaiting a repoint; a quiet scheduler holds none. */
  get pendingCount(): number {
    return this.timersByHandle.size
  }

  clear(): void {
    for (const timer of this.timersByHandle.values()) {
      clearTimeout(timer)
    }
    this.timersByHandle.clear()
  }
}
