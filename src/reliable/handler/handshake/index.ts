import type { HandlerContext } from '../../../channel/context/index.ts'
import type { PacketAddress } from '../../../udp/packet/index.ts'
import type { PeerEngine, ReliablePeer } from '../../peer/index.ts'

/**
 * One role's side of getting connected
 */
export type Handshake = {
  /**
   * The only peer to listen to, or null
   */
  readonly server: PeerEngine | null

  /**
   * Settles once connected to a server
   */
  readonly connected: Promise<ReliablePeer>

  /**
   * Begins once the channel is up
   * @param context pipeline slot to send from
   */
  start(context: HandlerContext): void

  /**
   * Repeats or gives up on whatever is overdue
   * @param context pipeline slot to send from
   * @param now current time in ms
   */
  tick(context: HandlerContext, now: number): void

  /**
   * Reads a handshake packet
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param sender who sent it
   * @param now current time in ms
   */
  read(
    context: HandlerContext,
    bytes: Uint8Array,
    sender: PacketAddress,
    now: number,
  ): void

  /**
   * Hears about an error on the socket
   * @param error whatever was thrown
   */
  interrupt(error: unknown): void

  /**
   * Gives up for good
   * @param error why
   */
  stop(error: Error): void
}
