import { PacketKind, dataHeaderSize } from '../../packet/index.ts'
import { writeUint32 } from '../write/index.ts'

/**
 * A hang up sized like a data header
 * @param session the session id
 */
export const disconnectPacket = (session: number): Uint8Array => {
  const bytes = new Uint8Array(dataHeaderSize)
  bytes[0] = PacketKind.disconnect
  writeUint32(bytes, 1, session)

  return bytes
}
