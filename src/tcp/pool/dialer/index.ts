import type { Bootstrap, ConnectOptions } from '../../client/index.ts'
import type { Channel } from '../../../channel/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import type { DialOutcome } from '../outcome/index.ts'

/**
 * Cancellation handle for a single outbound dial
 */
export type DialAbort = {
  /**
   * Combined signal passed to bootstrap.connect
   */
  readonly signal: AbortSignal

  /**
   * Whether the dial timer fired
   */
  readonly isTimedOut: () => boolean

  /**
   * Clears the dial timer and abort listeners
   */
  readonly dispose: () => void
}

/**
 * Outbound connection dialer with combined close, caller and timeout cancellation
 * @class
 */
export class PoolDialer {
  /**
   * Bootstrap used to dial outbound connections
   */
  private readonly bootstrap: Bootstrap

  /**
   * Destination address passed to bootstrap.connect
   */
  private readonly address: ConnectOptions

  /**
   * Aborts every in-flight dial on close or drain
   */
  private readonly closeController: AbortController

  /**
   * Count of in-flight connection dials
   */
  private activeCount: number

  /**
   * Builds an outbound dialer for a pool target
   * @param bootstrap client bootstrap opening connections
   * @param address target TCP or Unix address
   */
  public constructor(bootstrap: Bootstrap, address: ConnectOptions) {
    this.bootstrap = bootstrap
    this.address = address
    this.closeController = new AbortController()
    this.activeCount = 0
  }

  /**
   * Count of connections currently being established
   */
  public get active(): number {
    return this.activeCount
  }

  /**
   * Cancels every in-flight and subsequent dial
   * @param reason abort error delivered to dials
   */
  public abort(reason: Error): void {
    this.closeController.abort(reason)
  }

  /**
   * Dials one outbound connection with optional timeout and caller abort signal
   * @param timeout milliseconds allowed before timeout, or 0
   * @param callerSignal optional caller abort signal
   */
  public async connect(
    timeout: number,
    callerSignal?: AbortSignal,
  ): Promise<DialOutcome> {
    this.activeCount += 1
    const dial = this.begin(timeout, callerSignal)

    let channel: Channel | null = null
    let error: unknown = null
    try {
      channel = await this.bootstrap.connect(this.address, {
        /**
         * Cancels the dial on pool close, timeout or caller abort
         */
        signal: dial.signal,
      })
    } catch (cause) {
      error = cause
    } finally {
      dial.dispose()
      this.activeCount -= 1
    }

    return {
      channel,
      error,
      timedOut: dial.isTimedOut(),
    }
  }

  /**
   * Links pool close, optional caller signal and optional timeout into one dial signal
   * @param timeout milliseconds allowed before timeout, or 0
   * @param callerSignal optional caller abort signal
   */
  private begin(
    timeout: number,
    callerSignal: AbortSignal | undefined,
  ): DialAbort {
    const closeSignal = this.closeController.signal
    if (timeout === 0 && callerSignal === undefined) {
      return {
        signal: closeSignal,
        isTimedOut: (): boolean => false,
        dispose: (): void => undefined,
      }
    }

    const controller = new AbortController()
    let timedOut = false
    let timer: RuntimeTimeout | null = null
    let onCloseAbort: (() => void) | null = null
    let onCallerAbort: (() => void) | null = null

    if (closeSignal.aborted) {
      controller.abort(closeSignal.reason)
    } else if (callerSignal?.aborted === true) {
      controller.abort(callerSignal.reason)
    } else {
      onCloseAbort = (): void => {
        controller.abort(closeSignal.reason)
      }
      closeSignal.addEventListener('abort', onCloseAbort, {
        /**
         * Fires at most once
         */
        once: true,
      })

      if (callerSignal !== undefined) {
        onCallerAbort = (): void => {
          controller.abort(callerSignal.reason)
        }
        callerSignal.addEventListener('abort', onCallerAbort, {
          /**
           * Fires at most once
           */
          once: true,
        })
      }

      if (timeout > 0) {
        timer = setTimeout((): void => {
          timedOut = true
          controller.abort(new Error('Acquire timed out'))
        }, timeout)
        timer.unref()
      }
    }

    return {
      signal: controller.signal,
      isTimedOut: (): boolean => timedOut,
      dispose: (): void => {
        if (timer !== null) {
          clearTimeout(timer)
          timer = null
        }

        if (onCloseAbort !== null) {
          closeSignal.removeEventListener('abort', onCloseAbort)
          onCloseAbort = null
        }

        if (callerSignal !== undefined && onCallerAbort !== null) {
          callerSignal.removeEventListener('abort', onCallerAbort)
          onCallerAbort = null
        }
      },
    }
  }
}
