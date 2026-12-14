import type { HandlerContext } from '../../../context/slot/index.ts'
import type { LifecycleCallbacks } from '../../lifecycle/index.ts'
import type { Outcome } from '../../outcome/index.ts'

/**
 * Sees things travelling from the socket up towards the app
 */
export type InboundHandler<I = unknown> = {
  /**
   * The connection is up and ready to use
   * @param context pipeline position
   */
  channelActive?(context: HandlerContext): Outcome

  /**
   * The connection has gone, no more reads or writes
   * @param context pipeline position
   */
  channelInactive?(context: HandlerContext): Outcome

  /**
   * Called once per message, bytes or whatever earlier decoders produced
   * @param context where to pass things on
   * @param message whatever came in
   */
  channelRead?(context: HandlerContext, message: I): Outcome

  /**
   * Fires after the reads from one socket chunk are done
   * @param context where to pass things on
   */
  channelReadComplete?(context: HandlerContext): Outcome

  /**
   * Check channel.isWritable to see which way it went
   * @param context where to pass things on
   */
  channelWritabilityChanged?(context: HandlerContext): Outcome

  /**
   * Catches custom events like idle notifications
   * @param context where to pass things on
   * @param event anything fired with fireUserEventTriggered
   */
  userEventTriggered?(context: HandlerContext, event: unknown): Outcome

  /**
   * Something threw further down the line
   * @param context where to pass things on
   * @param error whatever was thrown
   */
  exceptionCaught?(context: HandlerContext, error: unknown): Outcome
} & LifecycleCallbacks
