import { ByteBuf } from '../../../buffer/index.ts'
import {
  DatagramPacket,
  type PacketAddress,
} from '../../../datagram/packet/index.ts'
import type { HandlerContext } from '../../context/index.ts'
import type { OutboundHandler } from '../../handler/index.ts'

/**
 * The channel side the head hands finished bytes to
 */
export type Sink = {
  /**
   * True for UDP, where packets keep their own recipient
   */
  readonly datagram: boolean

  /**
   * Queues the bytes without writing them yet
   * @param bytes encoded output
   * @param recipient UDP target, or null for the connected peer
   */
  send(bytes: Uint8Array, recipient: PacketAddress | null): Promise<void>

  /**
   * Pushes everything queued out to the socket
   */
  flush(): Promise<void>

  /**
   * Tears the channel down
   */
  close(): Promise<void>
}

/**
 * Last stop for outbound calls, turns messages into bytes for the sink
 * @class
 */
export class HeadHandler implements OutboundHandler {
  /**
   * Where bytes end up, normally the channel itself
   */
  private readonly sink: Sink

  /**
   * Hooks the head up to its channel
   * @param sink usually the channel that owns the pipeline
   */
  public constructor(sink: Sink) {
    this.sink = sink
  }

  /**
   * Accepts ByteBufs, raw bytes and, on UDP, packets, rejecting anything else
   * @param context unused, the head has nowhere further to go
   * @param message should be fully encoded by now
   */
  public write(context: HandlerContext, message: unknown): Promise<void> {
    if (message instanceof DatagramPacket) {
      if (!this.sink.datagram) {
        return Promise.reject(new TypeError('Packet needs a datagram channel'))
      }

      return this.sink.send(message.content.toUint8Array(), message.recipient)
    }

    const bytes = this.bytesOf(message)
    if (bytes === null) {
      return Promise.reject(new TypeError('Message type is not supported'))
    }

    return this.sink.send(bytes, null)
  }

  /**
   * Straight through to the sink
   */
  public flush(): Promise<void> {
    return this.sink.flush()
  }

  /**
   * Straight through to the sink
   */
  public close(): Promise<void> {
    return this.sink.close()
  }

  /**
   * Null for anything that isn't a ByteBuf or Uint8Array
   * @param message an outbound message
   */
  private bytesOf(message: unknown): Uint8Array | null {
    if (message instanceof ByteBuf) return message.toUint8Array()
    if (message instanceof Uint8Array) return message

    return null
  }
}
