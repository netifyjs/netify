import type {
  RuntimeSocket,
  RuntimeSocketHandler,
} from '../../../runtime/types/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import type { ThreadLink } from '../../../threads/link/index.ts'
import { ThreadPeer } from '../../../threads/peer/index.ts'
import type { SocketData } from '../../dispatcher/index.ts'

/**
 * Stands in for a TCP socket held by a connection thread
 * @class
 */
export class TcpThreadSocket
  extends ThreadPeer
  implements RuntimeSocket<SocketData>
{
  /**
   * The channel, or undefined
   */
  public data: SocketData

  /**
   * Peer IP
   */
  public readonly remoteAddress: string

  /**
   * Peer port
   */
  public readonly remotePort: number

  /**
   * Lifecycle callbacks
   */
  private readonly handler: RuntimeSocketHandler<SocketData>

  /**
   * @param link thread holding the real socket
   * @param id its id on that thread
   * @param handler lifecycle callbacks
   * @param address peer IP
   * @param port peer port
   */
  public constructor(
    link: ThreadLink,
    id: number,
    handler: RuntimeSocketHandler<SocketData>,
    address: string,
    port: number,
  ) {
    super(link, id)

    this.data = undefined
    this.remoteAddress = address
    this.remotePort = port
    this.handler = handler
    this.state = ThreadPeer.open
  }

  /**
   * Sends bytes and says how many were taken, -1 once it's closed
   * @param bytes copied on the way out
   * @param offset first byte
   * @param length how many
   */
  public write(bytes: Uint8Array, offset = 0, length?: number): number {
    if (this.state !== ThreadPeer.open) return -1
    if (!this.takes()) return 0

    const end = length === undefined ? bytes.length : offset + length
    const part =
      offset === 0 && end === bytes.length ? bytes : bytes.subarray(offset, end)
    this.link.outbox.bytes(ThreadKind.binary, this.id, part)
    this.count(part.length)
    return part.length
  }

  /**
   * Closes it once everything sent so far is out
   */
  public end(): void {
    if (this.state !== ThreadPeer.open) return

    this.tell(ThreadKind.end)
    this.state = ThreadPeer.closing
    this.release()
  }

  /**
   * Turns small write batching off or on
   * @param enabled whether it's off
   */
  public setNoDelay(enabled: boolean): void {
    this.set(ThreadKind.noDelay, enabled ? 1 : 0)
  }

  /**
   * Turns TCP keep-alive on or off
   * @param enabled which one
   */
  public setKeepAlive(enabled: boolean): void {
    this.set(ThreadKind.keepAlive, enabled ? 1 : 0)
  }

  /**
   * Sets how long it may be silent
   * @param seconds 0 for as long as it likes
   */
  public timeout(seconds: number): void {
    this.set(ThreadKind.idle, seconds)
  }

  /**
   * Hands bytes to the channel
   * @param bytes what arrived
   */
  public receive(bytes: Uint8Array): void {
    if (this.isHeld) {
      this.hold((): void => {
        this.handler.data?.(this, bytes)
      })
      return
    }

    this.handler.data?.(this, bytes)
  }

  /**
   * Notes that the real socket is gone
   * @param error what closed it, or null
   */
  public ended(error: Error | null): void {
    this.finish((): void => {
      this.handler.close?.(this, error ?? undefined)
    })
  }

  /**
   * Notes that the thread died with the real socket
   */
  public lost(): void {
    this.ended(new Error('Thread exited'))
  }

  /**
   * Tells the channel it can send again
   */
  protected drained(): void {
    this.handler.drain?.(this)
  }

  /**
   * Changes a socket setting on the thread
   * @param kind which one
   * @param value the new value
   */
  private set(kind: number, value: number): void {
    if (this.state !== ThreadPeer.closed) {
      this.link.outbox.count(kind, this.id, value)
    }
  }
}
