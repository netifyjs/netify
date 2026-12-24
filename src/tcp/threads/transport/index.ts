import { SocketTransport } from '../../../channel/transport/index.ts'
import type { RuntimeSocket } from '../../../runtime/types/index.ts'

/**
 * Socket that says when it stops taking everything
 * @class
 */
export class TcpThreadTransport extends SocketTransport {
  /**
   * Hears that it took less than it was given
   */
  private readonly blocked: () => void

  /**
   * @param socket the socket
   * @param blocked hears that it took less than it was given
   */
  public constructor(socket: RuntimeSocket, blocked: () => void) {
    super(socket)
    this.blocked = blocked
  }

  /**
   * Sends bytes
   * @param bytes what to send
   */
  public override write(bytes: Uint8Array): number {
    return this.check(super.write(bytes), bytes.length)
  }

  /**
   * Sends part of an array
   * @param bytes where the bytes are
   * @param offset first byte
   * @param length how many
   */
  public override writeRange(
    bytes: Uint8Array,
    offset: number,
    length: number,
  ): number {
    return this.check(super.writeRange(bytes, offset, length), length)
  }

  /**
   * Sends bytes nobody will change
   * @param bytes what to send
   */
  public override writeOwned(bytes: Uint8Array): number {
    return this.check(super.writeOwned(bytes), bytes.length)
  }

  /**
   * Passes on how much was taken
   * @param taken bytes the socket took
   * @param size bytes it was given
   */
  private check(taken: number, size: number): number {
    if (taken >= 0 && taken < size) this.blocked()
    return taken
  }
}
