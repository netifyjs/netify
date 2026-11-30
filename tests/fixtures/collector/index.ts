import {
  InboundHandlerAdapter,
  type HandlerContext,
} from '../../../src/channel/index.ts'
import { ByteBuf } from '../../../src/buffer/index.ts'

/**
 * Someone waiting on a given number of bytes
 */
type Waiter = {
  /**
   * How many bytes they want
   */
  readonly size: number

  /**
   * Hands the bytes over once they're in
   */
  readonly resolve: (bytes: Uint8Array) => void
}

/**
 * Piles up incoming bytes and notes when the channel goes away
 * @class
 */
export class Collector extends InboundHandlerAdapter {
  /**
   * Resolves when the channel goes away
   */
  public readonly inactive: Promise<void>

  /**
   * Everything read so far that nobody has claimed
   */
  private readonly buffer: ByteBuf

  /**
   * Waiters still short of bytes, oldest first
   */
  private readonly waiters: Waiter[]

  /**
   * Behind the inactive promise
   */
  private readonly deactivation: PromiseWithResolvers<undefined>

  /**
   * Starts empty with the inactive promise pending
   */
  public constructor() {
    super()

    this.buffer = ByteBuf.allocate()
    this.waiters = []
    this.deactivation = Promise.withResolvers<undefined>()
    this.inactive = this.deactivation.promise
  }

  /**
   * Resolves once this many bytes have arrived
   * @param size how many to wait for
   */
  public waitFor(size: number): Promise<Uint8Array> {
    const { promise, resolve } = Promise.withResolvers<Uint8Array>()

    this.waiters.push({ size, resolve })
    this.settle()
    return promise
  }

  /**
   * Same as waitFor but decoded as UTF-8
   * @param size how many bytes to read
   */
  public async text(size: number): Promise<string> {
    return new TextDecoder().decode(await this.waitFor(size))
  }

  /**
   * Lets the inactive promise go
   */
  public override channelInactive(): void {
    this.deactivation.resolve(undefined)
  }

  /**
   * Keeps buffers and forwards anything else
   * @param context used to pass non-buffers along
   * @param message whatever came off the wire
   */
  public override async channelRead(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (!(message instanceof ByteBuf)) {
      await context.fireChannelRead(message)
      return
    }

    this.buffer.writeBytes(message)
    this.settle()
  }

  /**
   * Pays out any waiters that now have enough
   */
  private settle(): void {
    for (
      let waiter = this.waiters[0];
      waiter !== undefined && waiter.size <= this.buffer.readableBytes;
      waiter = this.waiters[0]
    ) {
      this.waiters.shift()
      waiter.resolve(this.buffer.readBytes(waiter.size))
    }
  }
}
