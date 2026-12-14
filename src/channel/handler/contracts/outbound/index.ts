import type { HandlerContext } from '../../../context/slot/index.ts'
import type { LifecycleCallbacks } from '../../lifecycle/index.ts'

/**
 * Sees things travelling from the app down towards the socket
 */
export type OutboundHandler<O = unknown> = {
  /**
   * Turns a message into something the next handler takes
   * @param context where to pass things on
   * @param message what the app or a later handler wrote
   */
  write?(context: HandlerContext, message: O): void

  /**
   * Asks for everything written so far to go out
   * @param context where to pass things on
   */
  flush?(context: HandlerContext): void

  /**
   * Starts closing the connection
   * @param context where to pass things on
   */
  close?(context: HandlerContext): void
} & LifecycleCallbacks
