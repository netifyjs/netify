import type { ByteBuf } from '../../../buffer/index.ts'
import type { RuntimeThread } from '../../../runtime/types/index.ts'
import { ThreadError } from '../../../threads/error/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import {
  ThreadLink,
  type ThreadLinkEvents,
} from '../../../threads/link/index.ts'
import { AddressBook } from '../book/index.ts'
import { AddressList } from '../list/index.ts'

/**
 * Who hears about datagrams
 */
export type UdpThreadEvents = {
  /**
   * Hears about a datagram that arrived
   */
  received(
    bytes: Uint8Array,
    local: number,
    port: number,
    hostname: string,
  ): void

  /**
   * Hears about datagrams that never went out
   */
  lost(count: number): void

  /**
   * Hears about an error on one of the thread's sockets
   */
  broken(error: Error): void

  /**
   * Hears about room after a send was turned down
   */
  drained(): void
}

/**
 * The main thread's side of a thread holding UDP sockets
 * @class
 */
export class UdpThreadLink extends ThreadLink {
  /**
   * Who hears about datagrams
   */
  private readonly datagrams: UdpThreadEvents

  /**
   * Addresses this side numbered
   */
  private readonly book: AddressBook

  /**
   * Addresses the thread numbered
   */
  private readonly list: AddressList

  /**
   * Recipients of the packet being spread
   */
  private readonly recipients: number[]

  /**
   * @param thread the thread
   * @param events who it reports to
   * @param datagrams who hears about datagrams
   */
  public constructor(
    thread: RuntimeThread,
    events: ThreadLinkEvents,
    datagrams: UdpThreadEvents,
  ) {
    super(thread, 'udp', events)

    this.datagrams = datagrams
    this.book = new AddressBook(this.outbox)
    this.list = new AddressList()
    this.recipients = []
  }

  /**
   * Sends a packet to one peer
   * @param bytes copied into the batch
   * @param local socket it leaves through
   * @param port peer port
   * @param hostname peer address
   */
  public send(
    bytes: Uint8Array,
    local: number,
    port: number,
    hostname: string,
  ): void {
    this.outbox.bytes(
      ThreadKind.datagram,
      this.book.number(local, hostname, port),
      bytes,
    )
  }

  /**
   * Adds a peer to the next spread()
   * @param local socket it leaves through
   * @param port peer port
   * @param hostname peer address
   */
  public include(local: number, port: number, hostname: string): void {
    this.recipients.push(this.book.number(local, hostname, port))
  }

  /**
   * Sends a packet to everyone included since the last one
   * @param bytes copied into the batch once
   */
  public spread(bytes: Uint8Array): void {
    const { recipients } = this
    if (recipients.length === 0) return

    const batch = this.outbox.begin(ThreadKind.spread, recipients.length)
    for (const recipient of recipients) batch.writeUint32(recipient)

    batch.writeBytes(bytes)
    this.outbox.commit()
    recipients.length = 0
  }

  /**
   * Handles one record
   * @param kind what it means
   * @param id address and port, or a slot
   * @param size bytes that follow
   * @param batch positioned at those bytes
   */
  protected receive(
    kind: number,
    id: number,
    size: number,
    batch: ByteBuf,
  ): void {
    switch (kind) {
      case ThreadKind.datagram: {
        const sender = this.list.get(id)
        if (sender === null) return

        this.datagrams.received(
          UdpThreadLink.view(batch, size),
          sender.local,
          id & 0xffff,
          sender.hostname,
        )
        return
      }
      case ThreadKind.address:
        this.list.add(id, size, batch)
        return
      case ThreadKind.lost:
        this.datagrams.lost(batch.readUint32())
        return
      case ThreadKind.error:
        this.datagrams.broken(
          ThreadError.shared.decode(batch.readString(size)) ??
            new Error('Socket failed'),
        )
    }
  }

  /**
   * Lets sends go on through the other threads
   */
  protected override left(): void {
    this.datagrams.drained()
  }

  /**
   * Passes room on
   */
  protected override roomy(): void {
    this.datagrams.drained()
  }
}
