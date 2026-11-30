import {
  InboundHandlerAdapter,
  OutboundHandlerAdapter,
  type HandlerContext,
} from '../../../src/channel/index.ts'
import { ByteBuf } from '../../../src/buffer/index.ts'

/**
 * Turns incoming buffers into strings
 * @class
 */
export class TextDecoderHandler extends InboundHandlerAdapter {
  /**
   * Decodes buffers and leaves anything else alone
   * @param context where the result goes
   * @param message probably a buffer
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    return context.fireChannelRead(
      message instanceof ByteBuf ? message.toString() : message,
    )
  }
}

/**
 * Shouts every string that comes in
 * @class
 */
export class UpperHandler extends InboundHandlerAdapter {
  /**
   * Upper cases strings, passes the rest through
   * @param context next handler along
   * @param message hopefully a string
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    return context.fireChannelRead(
      typeof message === 'string' ? message.toUpperCase() : message,
    )
  }
}

/**
 * Turns outgoing strings into buffers
 * @class
 */
export class TextEncoderHandler extends OutboundHandlerAdapter {
  /**
   * Wraps strings as UTF-8 bytes on the way out
   * @param context where to write next
   * @param message string to encode, or anything else to forward
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    return context.write(
      typeof message === 'string' ? ByteBuf.fromString(message) : message,
    )
  }
}

/**
 * Sticks a fixed prefix on outgoing strings
 * @class
 */
export class PrefixHandler extends OutboundHandlerAdapter {
  /**
   * What goes in front of each string
   */
  private readonly prefix: string

  /**
   * Remembers what to prepend
   * @param prefix text to put in front
   */
  public constructor(prefix: string) {
    super()

    this.prefix = prefix
  }

  /**
   * Adds the prefix if it's a string
   * @param context where to write next
   * @param message outgoing message
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    return context.write(
      typeof message === 'string' ? `${this.prefix}${message}` : message,
    )
  }
}

/**
 * Sends whatever it reads straight back
 * @class
 */
export class EchoHandler extends InboundHandlerAdapter {
  /**
   * Writes and flushes it back without waiting
   * @param context used to write the reply
   * @param message what to echo
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    void context.writeAndFlush(message)
  }
}

/**
 * Blows up on every read
 * @class
 */
export class FaultyHandler extends InboundHandlerAdapter {
  /**
   * Throws straight away
   */
  public override channelRead(): void {
    throw new Error('Read failed')
  }
}

/**
 * Like FaultyHandler but fails asynchronously
 * @class
 */
export class AsyncFaultyHandler extends InboundHandlerAdapter {
  /**
   * Rejects after a tick
   */
  public override async channelRead(): Promise<void> {
    await Promise.resolve()
    throw new Error('Async read failed')
  }
}
