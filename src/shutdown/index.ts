import type { RuntimeTimeout } from '../runtime/types/index.ts'
import type { DrainOptions } from '../tcp/listener/drain/index.ts'

/**
 * Settings for graceful process shutdown
 */
export type ShutdownOptions = {
  /**
   * Milliseconds budgeted across all draining targets, 5000 by default
   */
  readonly timeout?: number

  /**
   * Process signals that trigger shutdown, SIGINT and SIGTERM by default
   */
  readonly signals?: readonly NodeJS.Signals[]

  /**
   * Receives errors thrown while draining or closing a target
   */
  readonly onError?: (error: unknown) => void

  /**
   * Calls process.exit once every target has finished, false by default
   */
  readonly exit?: boolean
}

/**
 * Anything that can drain or close during shutdown
 */
export type ShutdownTarget = {
  /**
   * Stops accepting new work and waits for open work to finish
   * @param options drain timeout and abort signal
   */
  drain?(options?: DrainOptions): Promise<void>

  /**
   * Closes the resource
   */
  close(): Promise<void>
}

/**
 * Watches process signals and drains or closes targets in order
 * @class
 */
export class Shutdown {
  /**
   * Default shutdown budget in milliseconds
   */
  public static readonly defaultTimeout: number = 5000

  /**
   * Default signals watched for shutdown
   */
  public static readonly defaultSignals: readonly NodeJS.Signals[] = [
    'SIGINT',
    'SIGTERM',
  ]

  /**
   * Targets drained or closed in order
   */
  private readonly targets: readonly ShutdownTarget[]

  /**
   * Milliseconds budgeted across all draining targets
   */
  private readonly timeout: number

  /**
   * Unique process signals watched for shutdown
   */
  private readonly signals: readonly NodeJS.Signals[]

  /**
   * Receives errors thrown by targets, or null
   */
  private readonly onError: ((error: unknown) => void) | null

  /**
   * Whether to exit the process once targets finish
   */
  private readonly exit: boolean

  /**
   * Bound handler attached to each watched signal
   */
  private readonly listener: () => void

  /**
   * Whether signal listeners are currently attached
   */
  private attached: boolean

  /**
   * Whether shutdown is currently running
   */
  private running: boolean

  /**
   * Whether shutdown has finished
   */
  private done: boolean

  /**
   * In-flight or settled shutdown promise, or null
   */
  private pending: Promise<void> | null

  /**
   * @param targets resources to drain or close in order
   * @param timeout milliseconds budgeted across all draining targets
   * @param signals unique process signals to watch
   * @param onError error callback, or null
   * @param exit whether to call process.exit afterwards
   */
  private constructor(
    targets: readonly ShutdownTarget[],
    timeout: number,
    signals: readonly NodeJS.Signals[],
    onError: ((error: unknown) => void) | null,
    exit: boolean,
  ) {
    this.targets = [...targets]
    this.timeout = timeout
    this.signals = signals
    this.onError = onError
    this.exit = exit
    this.attached = false
    this.running = false
    this.done = false
    this.pending = null
    this.listener = (): void => {
      void this.run()
    }
  }

  /**
   * Starts watching process signals for a list of targets
   * @param targets resources to drain or close in order
   * @param options timeout, signals, error hook and exit behaviour
   */
  public static watch(
    targets: readonly ShutdownTarget[],
    options: ShutdownOptions = {},
  ): Shutdown {
    const timeout = options.timeout ?? Shutdown.defaultTimeout
    const signals = Array.from<NodeJS.Signals>(
      new Set<NodeJS.Signals>(options.signals ?? Shutdown.defaultSignals),
    )
    const reason = Shutdown.refusal(timeout, signals)
    if (reason !== null) throw new RangeError(reason)

    const shutdown = new Shutdown(
      targets,
      timeout,
      signals,
      options.onError ?? null,
      options.exit ?? false,
    )
    shutdown.attach()
    return shutdown
  }

  /**
   * Whether shutdown is currently running
   */
  public get isRunning(): boolean {
    return this.running
  }

  /**
   * Whether shutdown has finished
   */
  public get isDone(): boolean {
    return this.done
  }

  /**
   * Triggers shutdown once and returns the shared completion promise
   */
  public run(): Promise<void> {
    if (this.pending !== null) return this.pending

    this.running = true
    this.pending = this.execute()
    return this.pending
  }

  /**
   * Detaches all signal listeners from the process
   */
  public stop(): void {
    if (!this.attached) return

    this.attached = false
    for (const signal of this.signals) {
      process.off(signal, this.listener)
    }
  }

  /**
   * Attaches the shared listener once per unique signal
   */
  private attach(): void {
    if (this.attached) return

    this.attached = true
    for (const signal of this.signals) {
      process.on(signal, this.listener)
    }
  }

  /**
   * Drains or closes each target in order within the timeout budget
   */
  private async execute(): Promise<void> {
    let failed = false
    const deadline = performance.now() + this.timeout

    try {
      for (const target of this.targets) {
        const remaining = Math.min(
          this.timeout,
          Math.max(0, Math.ceil(deadline - performance.now())),
        )

        try {
          if (target.drain !== undefined) {
            await target.drain({
              /**
               * Remaining shutdown budget in milliseconds
               */
              timeout: remaining,
            })
          } else {
            await Shutdown.closeWithin(target, remaining)
          }
        } catch (error) {
          failed = true
          this.report(error)
        }
      }
    } finally {
      this.running = false
      this.done = true
      this.stop()
    }

    if (this.exit) process.exit(failed ? 1 : 0)
  }

  /**
   * Closes one target within the remaining timeout budget
   * @param target resource without a drain hook
   * @param remaining milliseconds left in the shutdown budget
   */
  private static closeWithin(
    target: ShutdownTarget,
    remaining: number,
  ): Promise<void> {
    const closing = target.close()
    let timer: RuntimeTimeout | null = null
    let timedOut = false

    return new Promise<void>(
      (resolve: () => void, reject: (error: Error) => void): void => {
        timer = setTimeout((): void => {
          timedOut = true
          reject(new Error('Shutdown timed out'))
        }, remaining)
        timer.unref()

        void closing.then(
          (): void => {
            if (timer !== null) clearTimeout(timer)
            if (!timedOut) resolve()
          },
          (error: unknown): void => {
            if (timer !== null) clearTimeout(timer)
            if (!timedOut) {
              reject(
                error instanceof Error
                  ? error
                  : new Error('Shutdown failed', { cause: error }),
              )
            }
          },
        )
      },
    )
  }

  /**
   * Forwards a shutdown error without aborting remaining targets
   * @param error failure thrown by a target
   */
  private report(error: unknown): void {
    if (this.onError === null) return

    try {
      this.onError(error)
    } catch {
      return
    }
  }

  /**
   * Reason the options are unusable, or null
   * @param timeout milliseconds budgeted for shutdown
   * @param signals unique process signals to watch
   */
  private static refusal(
    timeout: number,
    signals: readonly NodeJS.Signals[],
  ): string | null {
    if (!Number.isFinite(timeout) || timeout < 0) return 'Timeout is invalid'
    if (signals.length === 0) return 'Signals cannot be empty'

    return null
  }
}
