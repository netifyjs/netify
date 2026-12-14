import type { WebSocketOpcode } from '../opcode/index.ts'

/**
 * Any one of the known opcodes
 */
export type WebSocketOpcodeValue =
  (typeof WebSocketOpcode)[keyof typeof WebSocketOpcode]
