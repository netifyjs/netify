import type { RuntimeUdpSocket } from '../../../runtime/types/index.ts'
import { DatagramTransport } from '../../transport/index.ts'

/**
 * UDP socket that says when it loses packets
 * @class
 */
export class UdpThreadTransport extends DatagramTransport {
  /**
   * Hears how many were lost
   */
  private readonly missed: (count: number) => void

  /**
   * @param socket the socket
   * @param missed hears how many were lost
   */
  public constructor(
    socket: RuntimeUdpSocket,
    missed: (count: number) => void,
  ) {
    super({ kind: 'bound', socket })
    this.missed = missed
  }

  /**
   * Counts lost packets
   * @param count how many
   */
  public override lose(count: number): void {
    super.lose(count)
    this.missed(count)
  }
}
