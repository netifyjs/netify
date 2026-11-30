import { InboundHandlerAdapter, type ChannelHandler } from '../handler/index.ts'
import type { Channel } from '../index.ts'
import type { HandlerContext } from '../context/index.ts'

/**
 * Your pipeline setup for a new channel, may be async
 */
export type ChannelSetup<C extends Channel = Channel> = (
  channel: C,
) => void | Promise<void>

/**
 * Sets up a channel's pipeline once, then gets out of the way
 * @class
 */
export class ChannelInitializer<
  C extends Channel = Channel,
> extends InboundHandlerAdapter {
  /**
   * What to run against each new channel
   */
  private readonly setup: ChannelSetup<C>

  /**
   * Wraps your setup so it can sit in a pipeline like any handler
   * @param setup adds handlers to the channel it's given
   */
  public constructor(setup: ChannelSetup<C>) {
    super()

    this.setup = setup
  }

  /**
   * Turns a setup function, an initializer or a plain handler into an initializer
   * @param handler what the bootstrap was given
   */
  public static of<C extends Channel>(
    handler: ChannelSetup<C> | ChannelHandler,
  ): ChannelInitializer<C> {
    if (handler instanceof ChannelInitializer) {
      return handler as ChannelInitializer<C>
    }

    if (typeof handler === 'function') {
      return new ChannelInitializer<C>(handler)
    }

    const name =
      handler.constructor.name === '' ? 'handler' : handler.constructor.name
    return new ChannelInitializer<C>((channel: C): void => {
      channel.pipeline.addLast<ChannelHandler>(name, handler)
    })
  }

  /**
   * Runs the setup against a channel
   * @param channel the channel being set up
   */
  public initialize(channel: C): void | Promise<void> {
    return this.setup(channel)
  }

  /**
   * Runs the setup when added by hand, then takes itself back out
   * @param context where it was added
   */
  public async handlerAdded(context: HandlerContext): Promise<void> {
    try {
      await this.setup(context.channel as C)
    } finally {
      if (context.pipeline.context(context.name) === context) {
        context.pipeline.remove<ChannelInitializer<C>>(context.name)
      }
    }
  }
}
