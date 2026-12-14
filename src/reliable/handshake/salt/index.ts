import { writeUint32 } from '../write/index.ts'

/**
 * Salt for key derivation, ties the keys to this session
 * @param salt the client's random number
 * @param session the session id
 */
export const keySalt = (salt: number, session: number): Uint8Array => {
  const bytes = new Uint8Array(8)
  writeUint32(bytes, 0, salt)
  writeUint32(bytes, 4, session)

  return bytes
}
