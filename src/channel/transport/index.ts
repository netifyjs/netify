import type { PacketAddress } from '../../datagram/packet/index.ts'

export { SocketTransport } from './socket/index.ts'

/**
 * One packet waiting to go out
 */
export type OutgoingDatagram = {
  /**
   * The bytes
   */
  readonly bytes: Uint8Array

  /**
   * Where it goes, or null for the connected peer
   */
  readonly recipient: PacketAddress | null
}

/**
 * What a channel needs from the underlying TCP or UDP socket
 */
export type Transport = {
  /**
   * True for UDP, where each write is its own packet
   */
  readonly datagram: boolean

  /**
   * Peer IP as the socket reports it
   */
  readonly remoteAddress: string

  /**
   * Peer port, paired with remoteAddress in logs and replies
   */
  readonly remotePort: number

  /**
   * Returns how many bytes actually went out, which can be fewer than given
   * @param bytes what to send
   * @param recipient UDP target, or null for the connected peer
   */
  write(bytes: Uint8Array, recipient: PacketAddress | null): number

  /**
   * Sends part of an array without making a view of it
   * @param bytes the array
   * @param offset where to start
   * @param length how many bytes
   */
  writeRange?(bytes: Uint8Array, offset: number, length: number): number

  /**
   * Sends many packets in one go, returns how many went out or -1 when closed
   * @param packets what to send, in order
   */
  writeBatch?(packets: readonly OutgoingDatagram[]): number

  /**
   * Shuts the socket down
   */
  end(): void

  /**
   * Used for backpressure when the pipeline can't keep up
   */
  pause(): void

  /**
   * Undoes pause
   */
  resume(): void
}
