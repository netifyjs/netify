import type { HandlerContext } from '../context/index.ts'

/**
 * Hooks every handler can have, inbound or outbound
 */
export type LifecycleCallbacks = {
  /**
   * Good place to set up timers or per-channel state
   * @param context the slot the handler was just given
   */
  handlerAdded?(context: HandlerContext): void | Promise<void>

  /**
   * Clean up anything handlerAdded started
   * @param context the slot that's going away
   */
  handlerRemoved?(context: HandlerContext): void | Promise<void>
}

/**
 * Sees things travelling from the socket up towards the app
 */
export type InboundHandler<I = unknown> = {
  /**
   * The connection is up and ready to use
   * @param context pipeline position
   */
  channelActive?(context: HandlerContext): void | Promise<void>

  /**
   * The connection has gone, no more reads or writes
   * @param context pipeline position
   */
  channelInactive?(context: HandlerContext): void | Promise<void>

  /**
   * Called once per message, bytes or whatever earlier decoders produced
   * @param context where to pass things on
   * @param message whatever came in
   */
  channelRead?(context: HandlerContext, message: I): void | Promise<void>

  /**
   * Fires after the reads from one socket chunk are done
   * @param context where to pass things on
   */
  channelReadComplete?(context: HandlerContext): void | Promise<void>

  /**
   * Check channel.isWritable to see which way it went
   * @param context where to pass things on
   */
  channelWritabilityChanged?(context: HandlerContext): void | Promise<void>

  /**
   * Catches custom events like idle notifications
   * @param context where to pass things on
   * @param event anything fired with fireUserEventTriggered
   */
  userEventTriggered?(
    context: HandlerContext,
    event: unknown,
  ): void | Promise<void>

  /**
   * Something upstream threw or rejected
   * @param context where to pass the error on if you don't want it
   * @param error whatever was thrown
   */
  exceptionCaught?(
    context: HandlerContext,
    error: unknown,
  ): void | Promise<void>
} & LifecycleCallbacks

/**
 * Sees things travelling from the app down towards the socket
 */
export type OutboundHandler<O = unknown> = {
  /**
   * Transform or inspect a message on its way out, then pass it on
   * @param context where to pass the write on
   * @param message what's being sent
   */
  write?(context: HandlerContext, message: O): Promise<void>

  /**
   * Takes sync writes directly, false to route them through write
   * @param context where the write is going
   * @param message what's being sent
   */
  writeSync?(context: HandlerContext, message: O): boolean

  /**
   * Asked to push queued writes out to the socket
   * @param context where to pass the flush on
   */
  flush?(context: HandlerContext): Promise<void>

  /**
   * Asked to shut the connection down
   * @param context where to pass the close on
   */
  close?(context: HandlerContext): Promise<void>
} & LifecycleCallbacks

/**
 * Anything you can add to a pipeline
 */
export type ChannelHandler = InboundHandler | OutboundHandler

/**
 * For handlers that sit on both directions, like codecs
 */
export type DuplexHandler = InboundHandler & OutboundHandler

/**
 * Method names like channelRead or exceptionCaught
 */
export type InboundEvent = Exclude<
  keyof InboundHandler,
  keyof LifecycleCallbacks
>

/**
 * Method names like write, flush and close
 */
export type OutboundEvent = Exclude<
  keyof OutboundHandler,
  keyof LifecycleCallbacks
>

export { DuplexHandlerAdapter } from './duplex/index.ts'
export { InboundHandlerAdapter } from './inbound/index.ts'
export { OutboundHandlerAdapter } from './outbound/index.ts'
