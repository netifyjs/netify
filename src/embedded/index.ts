import { ByteBuf } from '../buffer/index.ts'
import { Channel, type ChannelOptions } from '../channel/index.ts'
import type { ChannelHandler } from '../channel/handler/index.ts'
import type { Outbound } from '../channel/outbound/index.ts'
import { ConsoleLogger } from '../logger/index.ts'
import { EmbeddedCatcher } from './catcher/index.ts'
import { EmbeddedOutbound } from './outbound/index.ts'
import { EmbeddedTransport } from './transport/index.ts'

export { EmbeddedCatcher } from './catcher/index.ts'
export { EmbeddedOutbound } from './outbound/index.ts'
export { EmbeddedTransport } from './transport/index.ts'

/**
 * Channel settings an embedded channel takes, its outbound being its own
 */
export type EmbeddedOptions = Omit<ChannelOptions, 'outbound'>

/**
 * A channel with no socket for testing handlers, messages go in and out by hand
 * @class
 */
export class EmbeddedChannel extends Channel {
  /**
   * Where writes end up
   */
  private readonly recorder: EmbeddedOutbound

  /**
   * What reaches the end of the pipeline
   */
  private readonly catcher: EmbeddedCatcher

  /**
   * @param recorder where writes end up
   * @param options channel settings
   */
  private constructor(recorder: EmbeddedOutbound, options: EmbeddedOptions) {
    super(new EmbeddedTransport(), {
      ...options,
      /**
       * Quiet unless a test asks for logs
       */
      logger: options.logger ?? new ConsoleLogger({ level: 'silent' }),
      /**
       * Hands every write straight to the test
       */
      outbound: (): Outbound => recorder,
    })

    this.recorder = recorder
    this.catcher = new EmbeddedCatcher()
  }

  /**
   * An active channel running these handlers in order
   * @param handlers the pipeline, first to last
   */
  public static of(...handlers: ChannelHandler[]): EmbeddedChannel {
    return EmbeddedChannel.with({}, ...handlers)
  }

  /**
   * An active channel with settings, running these handlers in order
   * @param options channel settings
   * @param handlers the pipeline, first to last
   */
  public static with(
    options: EmbeddedOptions,
    ...handlers: ChannelHandler[]
  ): EmbeddedChannel {
    const channel = new EmbeddedChannel(new EmbeddedOutbound(), options)

    handlers.forEach((handler: ChannelHandler, index: number): void => {
      channel.pipeline.addLast<ChannelHandler>(
        `handler${String(index)}`,
        handler,
      )
    })
    channel.pipeline.addLast<EmbeddedCatcher>('embedded', channel.catcher)
    channel.activate()
    channel.checkException()

    return channel
  }

  /**
   * Messages that came out the far end and weren't read yet
   */
  public get inboundMessages(): readonly unknown[] {
    return this.catcher.messages
  }

  /**
   * Flushed writes that weren't read yet
   */
  public get outboundMessages(): readonly Uint8Array[] {
    return this.recorder.unread
  }

  /**
   * User events that reached the end of the pipeline
   */
  public get userEvents(): readonly unknown[] {
    return this.catcher.events
  }

  /**
   * Feeds messages in as if the socket read them, bytes as bytes
   * @param messages what arrives, in order
   */
  public writeInbound(...messages: unknown[]): boolean {
    for (const message of messages) {
      if (message instanceof Uint8Array) this.receiveBytes(message)
      else if (message instanceof ByteBuf) {
        this.receive(message, message.readableBytes)
      } else {
        this.receive(message, 0)
      }
    }

    this.checkException()
    return this.catcher.messages.length > 0
  }

  /**
   * The oldest message that came out the far end, or null
   */
  public readInbound<T>(): T | null {
    return (this.catcher.messages.shift() as T | undefined) ?? null
  }

  /**
   * Writes messages through the pipeline and flushes them
   * @param messages what's sent, in order
   */
  public writeOutbound(...messages: unknown[]): boolean {
    for (const message of messages) this.write(message)

    this.flush()
    this.checkException()
    return this.recorder.unread.length > 0
  }

  /**
   * The oldest flushed write, or null
   */
  public readOutbound(): Uint8Array | null {
    return this.recorder.take()
  }

  /**
   * Throws the first error no handler dealt with
   */
  public checkException(): void {
    const [error] = this.catcher.errors.splice(0, 1)
    if (error === undefined) return
    if (error instanceof Error) throw error

    throw new Error('Handler threw something that is not an error', {
      cause: error,
    })
  }

  /**
   * Lets pending promises and timers of zero run, then checks for errors
   */
  public async settle(): Promise<void> {
    await new Promise<void>((resolve: () => void): void => {
      setImmediate(resolve)
    })

    this.checkException()
  }

  /**
   * Closes the channel and says whether anything was left unread
   */
  public async done(): Promise<boolean> {
    await this.close()
    this.checkException()

    return this.catcher.messages.length > 0 || this.recorder.unread.length > 0
  }
}
