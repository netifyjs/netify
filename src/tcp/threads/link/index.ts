import type { ByteBuf } from '../../../buffer/index.ts'
import type {
  RuntimeRawConnection,
  RuntimeSocketHandler,
  RuntimeThread,
} from '../../../runtime/types/index.ts'
import { ThreadError } from '../../../threads/error/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import {
  ThreadLink,
  type ThreadLinkEvents,
} from '../../../threads/link/index.ts'
import type { SocketData } from '../../dispatcher/index.ts'
import { TcpThreadSocket } from '../socket/index.ts'

/**
 * Checks a connection before TLS starts, false turns it away
 */
export type TcpThreadGate = (
  address: string,
  raw: RuntimeRawConnection,
) => (() => void) | false

/**
 * The main thread's side of a thread holding TCP sockets
 * @class
 */
export class TcpThreadLink extends ThreadLink<TcpThreadSocket> {
  /**
   * Lifecycle callbacks for its sockets
   */
  private readonly handler: RuntimeSocketHandler<SocketData>

  /**
   * Checks connections before TLS starts, or null
   */
  private readonly gate: TcpThreadGate | null

  /**
   * What gives a raw connection's place back
   */
  private readonly places: Map<number, () => void>

  /**
   * Who hears that a raw connection is gone
   */
  private readonly watchers: Map<number, () => void>

  /**
   * @param thread the thread
   * @param events who it reports to
   * @param handler lifecycle callbacks for its sockets
   * @param gate checks connections before TLS starts, or null
   */
  public constructor(
    thread: RuntimeThread,
    events: ThreadLinkEvents,
    handler: RuntimeSocketHandler<SocketData>,
    gate: TcpThreadGate | null,
  ) {
    super(thread, 'tcp', events)

    this.handler = handler
    this.gate = gate
    this.places = new Map<number, () => void>()
    this.watchers = new Map<number, () => void>()
  }

  /**
   * Handles one record
   * @param kind what it means
   * @param id socket or raw connection it's about
   * @param size bytes that follow
   * @param batch positioned at those bytes
   */
  protected receive(
    kind: number,
    id: number,
    size: number,
    batch: ByteBuf,
  ): void {
    const socket = this.peers.get(id)
    if (socket === undefined) {
      this.greet(kind, id, size, batch)
      return
    }

    switch (kind) {
      case ThreadKind.binary:
        socket.receive(TcpThreadLink.view(batch, size))
        return
      case ThreadKind.busy:
        socket.backedUp(batch.readUint32())
        return
      case ThreadKind.ready:
        socket.backedUp(0)
        return
      case ThreadKind.check:
        socket.checked()
        return
      case ThreadKind.close:
        socket.ended(ThreadError.shared.decode(batch.readString(size)))
        this.forget(id)
        return
      case ThreadKind.handshake:
        this.handler.handshake?.(
          socket,
          batch.readUint8() === 1,
          ThreadError.shared.decode(batch.readString(size - 1)),
        )
        return
      case ThreadKind.timeout:
        this.handler.timeout?.(socket)
        return
      case ThreadKind.error:
        this.handler.error?.(
          socket,
          ThreadError.shared.decode(batch.readString(size)) ??
            new Error('Socket failed'),
        )
    }
  }

  /**
   * Gives every raw connection's place back once the thread is gone
   */
  protected override left(): void {
    for (const giveBack of this.places.values()) giveBack()
    this.places.clear()
    this.watchers.clear()
  }

  /**
   * Handles a record about somebody new
   * @param kind what it means
   * @param id socket or raw connection it's about
   * @param size bytes that follow
   * @param batch positioned at those bytes
   */
  private greet(kind: number, id: number, size: number, batch: ByteBuf): void {
    switch (kind) {
      case ThreadKind.open: {
        if (this.isClosing) {
          this.outbox.signal(ThreadKind.terminate, id)
          return
        }

        const port = batch.readUint16()
        const socket = this.socket(id, batch.readString(size - 2), port)

        this.peers.set(id, socket)
        this.handler.open?.(socket)
        return
      }
      case ThreadKind.handshake:
        this.handler.handshake?.(
          this.socket(id, '', 0),
          batch.readUint8() === 1,
          ThreadError.shared.decode(batch.readString(size - 1)),
        )
        return
      case ThreadKind.raw:
        this.check(id, batch.readString(size))
        return
      case ThreadKind.freed:
        this.places.get(id)?.()
        return
      case ThreadKind.taken:
        this.places.delete(id)
        return
      case ThreadKind.gone:
        this.watchers.get(id)?.()
        this.watchers.delete(id)
        this.places.delete(id)
    }
  }

  /**
   * Asks the gate about a connection that's starting TLS
   * @param id the raw connection
   * @param address peer IP
   */
  private check(id: number, address: string): void {
    const place = this.gate?.(address, {
      /**
       * Cuts it off on its thread
       */
      cut: (): void => {
        this.outbox.signal(ThreadKind.cut, id)
      },
      /**
       * Waits for the thread to say it's gone
       * @param listener hears about it
       */
      onClose: (listener: () => void): void => {
        this.watchers.set(id, listener)
      },
    })

    if (place === false) this.outbox.signal(ThreadKind.cut, id)
    else if (place !== undefined) this.places.set(id, place)
  }

  /**
   * Stands in for one of its sockets
   * @param id the socket
   * @param address peer IP
   * @param port peer port
   */
  private socket(id: number, address: string, port: number): TcpThreadSocket {
    return new TcpThreadSocket(this, id, this.handler, address, port)
  }
}
