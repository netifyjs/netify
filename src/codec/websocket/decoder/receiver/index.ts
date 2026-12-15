/**
 * Direct callback receiving decoded RFC 6455 frame slices
 * @param opcode four bit frame opcode
 * @param finalFragment whether the FIN bit is set
 * @param bytes backing payload array
 * @param start first payload byte offset
 * @param length payload byte count
 * @param ascii whether every byte is already proven to be 7-bit ASCII
 */
export type WebSocketFrameReceiver = (
  opcode: number,
  finalFragment: boolean,
  bytes: Uint8Array,
  start: number,
  length: number,
  ascii: boolean,
) => void
