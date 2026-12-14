/**
 * First byte of every packet, says what kind it is
 */
export const PacketKind = {
  /**
   * Client asking to connect
   */
  connect: 1,
  /**
   * Server saying yes
   */
  accept: 2,
  /**
   * Messages and acks
   */
  data: 3,
  /**
   * Either side hanging up
   */
  disconnect: 4,
  /**
   * Server asking the client to prove its address
   */
  challenge: 5,
  /**
   * Server refusing a client
   */
  refuse: 6,
} as const
