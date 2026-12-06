import type { HandlerContext } from '../context/index.ts'

/**
 * What an inbound method gives back, a promise only for async work
 */
export type Outcome = void | Promise<void>

/**
 * Hooks every handler can have, inbound or outbound
 */
export type LifecycleCallbacks = {
  /**
   * Good place to set up timers or per-channel state
   * @param context the slot the handler was just given
   */
  handlerAdded?(context: HandlerContext): void

  /**
   * Clean up anything handlerAdded started
   * @param context the slot that's going away
   */
  handlerRemoved?(context: HandlerContext): void
}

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

/**
 * Anything that can sit in a pipeline
 */
export type ChannelHandler = InboundHandler | OutboundHandler

/**
 * A handler that sees both directions
 */
export type DuplexHandler = InboundHandler & OutboundHandler

/**
 * Names of the inbound events
 */
export type InboundEvent = Exclude<
  keyof InboundHandler,
  keyof LifecycleCallbacks
>

/**
 * Names of the outbound events
 */
export type OutboundEvent = Exclude<
  keyof OutboundHandler,
  keyof LifecycleCallbacks
>

export { DuplexHandlerAdapter } from './duplex/index.ts'
export { InboundHandlerAdapter } from './inbound/index.ts'
export { OutboundHandlerAdapter } from './outbound/index.ts'
