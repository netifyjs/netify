import {
  type Outbound,
  type OutboundLimits,
  QueueFullError,
  StreamOutbound,
} from '../../../channel/outbound/index.ts'
import type { ByteBuf } from '../../../buffer/index.ts'
import type { RuntimeSocket } from '../../../runtime/types/index.ts'
import { ThreadClient } from '../../../threads/client/index.ts'
import { ThreadError } from '../../../threads/error/index.ts'
import { ThreadInbox } from '../../../threads/inbox/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import type { ThreadOutbox } from '../../../threads/outbox/index.ts'
import { TcpThreadTransport } from '../transport/index.ts'

/**
 * What each real socket carries
 */
export type TcpThreadState = TcpThreadClient | undefined

/**
 * A client's real TCP socket on a connection thread
 * @class
 */
export class TcpThreadClient extends ThreadClient<
  RuntimeSocket<TcpThreadState>
> {
  /**
   * Bytes waiting for the socket
   */
  public readonly outbound: Outbound

  /**
   * Records for the main thread
   */
  private readonly outbox: ThreadOutbox

  /**
   * Whether the main thread was told to wait
   */
  private stuck: boolean

  /**
   * @param id its id
   * @param socket the socket
   * @param limits what may wait for it
   * @param outbox records for the main thread
   */
  public constructor(
    id: number,
    socket: RuntimeSocket<TcpThreadState>,
    limits: OutboundLimits,
    outbox: ThreadOutbox,
  ) {
    super(id, socket)

    this.outbox = outbox
    this.stuck = false
    this.outbound = StreamOutbound.of(
      new TcpThreadTransport(socket, (): void => {
        this.block()
      }),
      limits,
      {
        /**
         * The transport says it first
         */
        writability: (): void => undefined,
        /**
         * Cuts it off
         * @param error what went wrong
         */
        failed: (error: Error): void => {
          this.fail(error)
        },
      },
    )
  }

  /**
   * Sends bytes, small ones are borrowed from the running batch
   * @param batch positioned at the bytes
   * @param size how many
   */
  public send(batch: ByteBuf, size: number): void {
    const { outbound } = this
    const start = batch.arrayOffset + batch.readerIndex

    if (size > ThreadInbox.chunkLimit) {
      outbound.write(batch.array.subarray(start, start + size))
    } else if (outbound.writeBorrowedRange === undefined) {
      outbound.write(batch.slice(batch.readerIndex, size))
    } else {
      outbound.writeBorrowedRange(batch.array, start, size)
    }

    outbound.flush()
  }

  /**
   * Sends what waited and says once it's all out
   */
  public drain(): void {
    this.outbound.drain()
    if (!this.stuck || this.outbound.pendingBytes > 0) return

    this.stuck = false
    this.outbox.signal(ThreadKind.ready, this.id)
  }

  /**
   * Closes it once everything is out
   */
  public end(): void {
    this.outbound.flushed().then(
      (): void => {
        this.socket.end()
      },
      (): void => undefined,
    )
  }

  /**
   * Drops what's waiting
   */
  public ended(): void {
    this.outbound.fail(new Error('Channel is closed'))
  }

  /**
   * Tells the main thread to wait
   */
  private block(): void {
    if (this.stuck) return

    this.stuck = true
    this.outbox.count(
      ThreadKind.busy,
      this.id,
      Math.max(1, this.outbound.pendingBytes),
    )
  }

  /**
   * Cuts it off over an overflow or a dead socket
   * @param error what went wrong
   */
  private fail(error: Error): void {
    if (error instanceof QueueFullError) {
      this.outbox.text(
        ThreadKind.error,
        this.id,
        ThreadError.shared.encode(error),
      )
    }

    this.outbound.fail(error)
    this.socket.terminate()
  }
}
