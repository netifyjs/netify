import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  InboundHandlerAdapter,
  type HandlerContext,
} from '../../../src/channel/index.ts'

/**
 * Notes every event it sees, then lets it carry on
 * @class
 */
export class Recorder extends InboundHandlerAdapter {
  /**
   * Event log like end:read or end:active
   */
  public readonly events: string[]

  /**
   * Every message that came through
   */
  public readonly messages: unknown[]

  /**
   * Errors it swallowed
   */
  public readonly errors: unknown[]

  /**
   * Tag that goes in front of each event
   */
  private readonly label: string

  /**
   * Pass in a shared list to see ordering across several recorders
   * @param label tag for its events
   * @param events list to push onto, own list if left out
   */
  public constructor(label: string, events: string[] = []) {
    super()

    this.label = label
    this.events = events
    this.messages = []
    this.errors = []
  }

  /**
   * Notes being added
   */
  public handlerAdded(): void {
    this.events.push(`${this.label}:added`)
  }

  /**
   * Notes being taken out
   */
  public handlerRemoved(): void {
    this.events.push(`${this.label}:removed`)
  }

  /**
   * Notes the channel coming up
   * @param context where to pass it on
   */
  public override channelActive(context: HandlerContext): Promise<void> {
    this.events.push(`${this.label}:active`)
    return context.fireChannelActive()
  }

  /**
   * Notes the channel going down
   * @param context next in line
   */
  public override channelInactive(context: HandlerContext): Promise<void> {
    this.events.push(`${this.label}:inactive`)
    return context.fireChannelInactive()
  }

  /**
   * Keeps a copy of the message and forwards it
   * @param context used to forward
   * @param message whatever arrived
   */
  public override channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    this.events.push(`${this.label}:read`)
    this.messages.push(message instanceof ByteBuf ? message.retain() : message)
    return context.fireChannelRead(message)
  }

  /**
   * Notes a read batch finishing
   * @param context where to pass it on
   */
  public override channelReadComplete(context: HandlerContext): Promise<void> {
    this.events.push(`${this.label}:complete`)
    return context.fireChannelReadComplete()
  }

  /**
   * Notes whether the channel can take writes now
   * @param context used to check writability and forward
   */
  public override channelWritabilityChanged(
    context: HandlerContext,
  ): Promise<void> {
    this.events.push(
      `${this.label}:${context.channel.isWritable ? 'writable' : 'unwritable'}`,
    )
    return context.fireChannelWritabilityChanged()
  }

  /**
   * Notes a user event
   * @param context next in line
   * @param event forwarded as is
   */
  public override userEventTriggered(
    context: HandlerContext,
    event: unknown,
  ): Promise<void> {
    this.events.push(`${this.label}:event`)
    return context.fireUserEventTriggered(event)
  }

  /**
   * Keeps the error and stops it here
   * @param context not used
   * @param error what went wrong
   */
  public override exceptionCaught(
    context: HandlerContext,
    error: unknown,
  ): void {
    this.events.push(`${this.label}:error`)
    this.errors.push(error)
  }
}
