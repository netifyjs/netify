import { PacketKind, protocolMagic, refuseSize } from '../../packet/index.ts'
import { writeUint32 } from '../write/index.ts'

/**
 * Refusal for a client
 * @param salt the client's random number
 * @param reason one of RefuseReason
 */
export const refusePacket = (salt: number, reason: number): Uint8Array => {
  const bytes = new Uint8Array(refuseSize)
  bytes[0] = PacketKind.refuse
  writeUint32(bytes, 1, protocolMagic)
  writeUint32(bytes, 5, salt)
  bytes[9] = reason

  return bytes
}
