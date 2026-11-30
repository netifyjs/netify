import { ByteBuf } from '../../../src/buffer/index.ts'
import { Channel, type ChannelHandler } from '../../../src/channel/index.ts'
import { MemoryLogger } from '../logger/index.ts'
import { Recorder } from '../recorder/index.ts'
import { FakeTransport } from '../transport/index.ts'

/**
 * Anything feed() knows how to turn into bytes
 */
export type Chunk = string | readonly number[] | Uint8Array

/**
 * Pipeline test rig with a Recorder sat at the end
 * @class
 */
export class Harness {
  /**
   * Channel under test
   */
  public readonly channel: Channel

  /**
   * Fake socket, handy for checking what got written
   */
  public readonly transport: FakeTransport

  /**
   * Catches whatever makes it through the handlers
   */
  public readonly recorder: Recorder

  /**
   * Collects logs so tests can look at them
   */
  public readonly logger: MemoryLogger

  /**
   * Resolves once activation has gone through the pipeline
   */
  public readonly ready: Promise<void>

  /**
   * Wires the handlers up in order and activates the channel
   * @param handlers handlers, first to last
   */
  public constructor(...handlers: ChannelHandler[]) {
    this.transport = new FakeTransport()
    this.logger = new MemoryLogger()
    this.recorder = new Recorder('end')
    this.channel = new Channel(this.transport, {
      /**
       * Keeps logs out of the test output
       */
      logger: this.logger,
    })

    handlers.forEach((handler: ChannelHandler, index: number): void => {
      this.channel.pipeline.addLast<ChannelHandler>(
        `handler${String(index)}`,
        handler,
      )
    })
    this.channel.pipeline.addLast<Recorder>('end', this.recorder)
    this.ready = this.channel.activate()
  }

  /**
   * Normalises a chunk to a byte array
   * @param chunk text, number list or bytes
   */
  private static bytesOf(chunk: Chunk): Uint8Array {
    if (typeof chunk === 'string') return new TextEncoder().encode(chunk)
    if (chunk instanceof Uint8Array) return chunk

    return Uint8Array.from(chunk)
  }

  /**
   * Pushes each chunk through as if it came off the socket
   * @param chunks fed one at a time, in order
   */
  public async feed(...chunks: Chunk[]): Promise<this> {
    await this.ready

    for (const chunk of chunks) {
      await this.channel.handleData(Harness.bytesOf(chunk))
    }

    return this
  }

  /**
   * What reached the end, as strings
   */
  public texts(): string[] {
    return this.recorder.messages.map((message: unknown): string =>
      message instanceof ByteBuf ? message.toString() : String(message),
    )
  }

  /**
   * What reached the end, as raw bytes
   */
  public bytes(): number[][] {
    return this.recorder.messages.map((message: unknown): number[] =>
      message instanceof ByteBuf ? [...message.toUint8Array()] : [],
    )
  }

  /**
   * Messages of the errors that got all the way through
   */
  public errors(): string[] {
    return this.recorder.errors.map((error: unknown): string =>
      error instanceof Error ? error.message : String(error),
    )
  }
}
