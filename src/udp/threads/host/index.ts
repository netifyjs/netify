import type { ByteBuf } from '../../../buffer/index.ts'
import { Runtime } from '../../../runtime/index.ts'
import type {
  RuntimeUdpSocket,
  RuntimeWorkerChannel,
} from '../../../runtime/types/index.ts'
import { ThreadError } from '../../../threads/error/index.ts'
import { ThreadHost } from '../../../threads/host/index.ts'
import { ThreadKind } from '../../../threads/kind/index.ts'
import type { ThreadStart } from '../../../threads/start/index.ts'
import { DatagramOutbound } from '../../outbound/index.ts'
import { DatagramTransport } from '../../transport/index.ts'
import { AddressBook } from '../book/index.ts'
import { AddressList } from '../list/index.ts'
import type { UdpThreadSetup } from '../setup/index.ts'
import { UdpThreadTransport } from '../transport/index.ts'

/**
 * One bound socket and what's waiting for it
 */
type Port = {
  /**
   * The socket
   */
  readonly socket: RuntimeUdpSocket

  /**
   * Packets on their way out
   */
  readonly outbound: DatagramOutbound
}

/**
 * Holds UDP sockets for a server on the main thread
 * @class
 */
export class UdpThreadHost extends ThreadHost<UdpThreadSetup> {
  /**
   * Socket on each local address, or null
   */
  private readonly ports: (Port | null)[]

  /**
   * Addresses this side numbered
   */
  private readonly book: AddressBook

  /**
   * Addresses the main thread numbered
   */
  private readonly list: AddressList

  /**
   * Packets lost since the main thread last heard
   */
  private missed: number

  /**
   * @param channel way to the main thread
   * @param start shared memory to use
   */
  public constructor(channel: RuntimeWorkerChannel, start: ThreadStart) {
    super(channel, start)

    this.ports = []
    this.book = new AddressBook(this.outbox)
    this.list = new AddressList()
    this.missed = 0
  }

  /**
   * Binds a socket per address, or changes their settings
   * @param setup addresses, port and settings
   */
  protected async listen(setup: UdpThreadSetup): Promise<void> {
    if (this.ports.length === 0) {
      const opened = await Promise.allSettled(
        setup.addresses.map((address: string, local: number): Promise<Port> =>
          this.bind(setup, address, local),
        ),
      )
      for (const port of opened) {
        this.ports.push(port.status === 'fulfilled' ? port.value : null)
      }

      const [first] = opened
      if (
        first?.status === 'rejected' &&
        this.ports.every((port: Port | null): boolean => port === null)
      ) {
        throw first.reason
      }
    }

    for (const port of this.ports) {
      if (port === null) continue

      if (setup.broadcast) port.socket.setBroadcast(true)
      if (setup.ttl !== null) port.socket.setTTL(setup.ttl)
    }

    this.confirm(setup.hostname, setup.port)
  }

  /**
   * Handles one record
   * @param kind what it means
   * @param id address and port, a slot or a count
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
      case ThreadKind.datagram:
        this.send(id, UdpThreadHost.view(batch, size))
        return
      case ThreadKind.spread: {
        const recipients = Array.from({ length: id }, (): number =>
          batch.readUint32(),
        )
        const bytes = UdpThreadHost.view(batch, size - id * 4)

        for (const recipient of recipients) this.send(recipient, bytes)
        return
      }
      case ThreadKind.address:
        this.list.add(id, size, batch)
        return
      case ThreadKind.stop:
        void this.stop()
    }
  }

  /**
   * Says what was lost while the main thread was behind
   */
  protected override roomy(): void {
    if (this.missed > 0) this.lose(0)
  }

  /**
   * Sends a packet
   * @param number address and port of the recipient
   * @param bytes nobody changes them afterwards
   */
  private send(number: number, bytes: Uint8Array): void {
    const recipient = this.list.get(number)
    const port = this.ports[recipient?.local ?? 0] ?? null
    if (recipient === null || port === null) {
      this.lose(1)
      return
    }

    port.outbound.sendRaw(
      bytes,
      { hostname: recipient.hostname, port: number & 0xffff },
      true,
    )
    port.outbound.flush()
  }

  /**
   * Counts lost packets and passes that on if there's room
   * @param count how many
   */
  private lose(count: number): void {
    this.missed += count
    if (this.outbox.isFull) return

    this.outbox.count(ThreadKind.lost, 0, this.missed)
    this.missed = 0
  }

  /**
   * Binds one address
   * @param setup port and settings
   * @param address local address
   * @param local its index
   */
  private async bind(
    setup: UdpThreadSetup,
    address: string,
    local: number,
  ): Promise<Port> {
    const socket = await Runtime.current.udpSocket({
      /**
       * Local address
       */
      hostname: address,
      /**
       * Port every thread shares
       */
      port: setup.port,
      /**
       * Lets the other threads bind it too
       */
      reusePort: true,
      /**
       * Wired to the main thread
       */
      socket: {
        /**
         * Passes a datagram on
         * @param _ the socket
         * @param bytes the datagram
         * @param port peer port
         * @param hostname peer address
         */
        data: (
          _: RuntimeUdpSocket,
          bytes: Uint8Array,
          port: number,
          hostname: string,
        ): void => {
          if (this.outbox.isFull) {
            this.missed += 1
            return
          }

          this.outbox.bytes(
            ThreadKind.datagram,
            this.book.number(local, hostname, port),
            bytes,
          )
        },
        /**
         * Sends what waited
         */
        drain: (): void => {
          this.ports[local]?.outbound.drain()
        },
        /**
         * Passes an error on
         * @param _ the socket
         * @param error what went wrong
         */
        error: (_: RuntimeUdpSocket, error: Error): void => {
          if (!DatagramTransport.isRefused(error)) this.complain(error)
        },
      },
    })
    const { receiveBufferSize, sendBufferSize } = setup
    if (receiveBufferSize !== null) {
      socket.resizeBuffer('receive', receiveBufferSize)
    }
    if (sendBufferSize !== null) socket.resizeBuffer('send', sendBufferSize)

    return { socket, outbound: this.outbound(setup, socket) }
  }

  /**
   * Queue in front of a socket
   * @param setup what may wait
   * @param socket the socket
   */
  private outbound(
    setup: UdpThreadSetup,
    socket: RuntimeUdpSocket,
  ): DatagramOutbound {
    const transport = new UdpThreadTransport(socket, (count: number): void => {
      this.lose(count)
    })
    transport.bind({
      /**
       * Passes an error on
       * @param error what went wrong
       */
      failed: (error: Error): void => {
        this.complain(error)
      },
    })

    return new DatagramOutbound(transport, ThreadHost.limits(setup), {
      /**
       * The main thread keeps its own count
       */
      writability: (): void => undefined,
      /**
       * Passes an error on
       * @param error what went wrong
       */
      failed: (error: Error): void => {
        this.complain(error)
      },
    })
  }

  /**
   * Passes an error on a socket to the main thread
   * @param error what went wrong
   */
  private complain(error: Error): void {
    this.outbox.text(ThreadKind.error, 0, ThreadError.shared.encode(error))
  }

  /**
   * Closes the sockets once everything is out
   */
  private async stop(): Promise<void> {
    await Promise.all(
      this.ports.map(async (port: Port | null): Promise<void> => {
        await port?.outbound.flushed()
        port?.socket.close()
        await port?.socket.released
      }),
    )

    this.outbox.signal(ThreadKind.stop, 0)
  }
}
