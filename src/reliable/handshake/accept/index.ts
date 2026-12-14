import type { Terms } from '../../terms/index.ts'
import {
  PacketKind,
  acceptSize,
  acceptTerms,
  keySize,
  protocolMagic,
} from '../../packet/index.ts'
import { writeUint32 } from '../write/index.ts'

/**
 * The server letting a client in
 * @param salt the client's random number
 * @param session the new session id
 * @param publicKey the server's key, or null
 * @param terms the server's limits
 */
export const acceptPacket = (
  salt: number,
  session: number,
  publicKey: Uint8Array | null,
  terms: Terms,
): Uint8Array => {
  const bytes = new Uint8Array(acceptSize + (publicKey === null ? 0 : keySize))
  bytes[0] = PacketKind.accept
  writeUint32(bytes, 1, protocolMagic)
  writeUint32(bytes, 5, salt)
  writeUint32(bytes, 9, session)
  terms.write(bytes, acceptTerms)
  if (publicKey !== null) bytes.set(publicKey, acceptSize)

  return bytes
}
