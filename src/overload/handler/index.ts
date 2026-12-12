import type { HandlerContext } from '../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import type { EventLoopMonitor } from '../monitor/index.ts'

/**
 * Action taken on a shed inbound message
 */
export type OverloadAction = 'drop' | 'close'

/**
 * Settings for inbound overload shedding
 */
export type OverloadHandlerOptions = {
  /**
   * Monitor supplying the current overload state
   */
  readonly monitor: EventLoopMonitor

  /**
   * Whether to drop the message or close the channel, drop by default
   */
  readonly action?: OverloadAction

  /**
   * Returns true for messages allowed through during overload
   */
  readonly exempt?: (context: HandlerContext, message: unknown) => boolean

  /**
   * Invoked for each shed message before applying the action
   */
  readonly onShed?: (context: HandlerContext, message: unknown) => void
}

/**
 * Sheds inbound messages across shared channels while the monitor is overloaded
 * @class
 */
export class OverloadHandler extends InboundHandlerAdapter {
  /**
   * Monitor supplying the overload flag
   */
  private readonly monitor: EventLoopMonitor

  /**
   * Behaviour applied to shed messages
   */
  private readonly action: OverloadAction

  /**
   * Exemption predicate, or null
   */
  private readonly exempt:
    ((context: HandlerContext, message: unknown) => boolean) | null

  /**
   * Shed notification callback, or null
   */
  private readonly onShed:
    ((context: HandlerContext, message: unknown) => void) | null

  /**
   * Total messages shed so far
   */
  private shedCount: number

  /**
   * Builds a shared handler backed by an event loop monitor
   * @param options monitor, shed action, exemption predicate and callback
   */
  public constructor(options: OverloadHandlerOptions) {
    super()

    this.monitor = options.monitor
    this.action = options.action ?? 'drop'
    this.exempt = options.exempt ?? null
    this.onShed = options.onShed ?? null
    this.shedCount = 0
  }

  /**
   * Total messages shed since creation
   */
  public get shed(): number {
    return this.shedCount
  }

  /**
   * Forwards messages normally, or sheds non-exempt traffic during overload
   * @param context pipeline position
   * @param message inbound message
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (!this.monitor.isOverloaded) {
      context.fireChannelRead(message)
      return
    }

    if (this.exempt?.(context, message) === true) {
      context.fireChannelRead(message)
      return
    }

    this.shedCount += 1
    this.onShed?.(context, message)
    if (this.action === 'close') void context.close()
  }
}
