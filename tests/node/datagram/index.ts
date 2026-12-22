import { type Socket, createSocket } from 'node:dgram'
import { once } from 'node:events'
import { type AddressInfo } from 'node:net'

/**
 * Where a test UDP socket binds
 */
export type TestDatagramOptions = {
  /**
   * Address to bind
   */
  readonly hostname: string

  /**
   * Port to bind
   */
  readonly port?: number

  /**
   * Callbacks for packets
   */
  readonly socket?: {
    /**
     * Packet came in
     */
    readonly data?: (
      socket: TestDatagram,
      bytes: Buffer,
      port: number,
      address: string,
    ) => void
  }
}

/**
 * Node UDP socket with the methods of a Bun one
 * @class
 */
export class TestDatagram {
  /**
   * Socket underneath
   */
  private readonly socket: Socket

  /**
   * Port it got
   */
  public readonly port: number

  /**
   * @param socket bound socket
   */
  private constructor(socket: Socket) {
    this.socket = socket
    this.port = socket.address().port
  }

  /**
   * Binds a socket
   * @param options where to bind and who hears about it
   */
  public static async open(
    options: TestDatagramOptions,
  ): Promise<TestDatagram> {
    const socket = createSocket('udp4')
    socket.bind(options.port ?? 0, options.hostname)
    await once(socket, 'listening')

    const opened = new TestDatagram(socket)
    socket.on('message', (bytes: Buffer, sender: AddressInfo): void => {
      options.socket?.data?.(opened, bytes, sender.port, sender.address)
    })
    return opened
  }

  /**
   * Sends one packet
   * @param bytes what to send
   * @param port where it goes
   * @param hostname who gets it
   */
  public send(bytes: Uint8Array, port: number, hostname: string): boolean {
    this.socket.send(bytes, port, hostname)
    return true
  }

  /**
   * Lets go of the port
   */
  public close(): void {
    this.socket.close()
  }
}
