/**
 * Opcodes from RFC 6455
 */
export const WebSocketOpcode = {
  /**
   * Carries on a fragmented message
   */
  CONTINUATION: 0x0,
  /**
   * UTF-8 text
   */
  TEXT: 0x1,
  /**
   * Raw bytes
   */
  BINARY: 0x2,
  /**
   * Starts or answers a close
   */
  CLOSE: 0x8,
  /**
   * Asks the peer for a pong
   */
  PING: 0x9,
  /**
   * Answers a ping, or works as a heartbeat
   */
  PONG: 0xa,
} as const

/**
 * Any one of the known opcodes
 */
export type WebSocketOpcodeValue =
  (typeof WebSocketOpcode)[keyof typeof WebSocketOpcode]
