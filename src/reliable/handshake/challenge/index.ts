import {
  PacketKind,
  challengeSize,
  cookieSize,
  protocolMagic,
} from '../../packet/index.ts'
import { writeUint32 } from '../write/index.ts'

/**
 * The server's cookie for a client to send back
 * @param salt the client's random number
 * @param time cookie issue time
 * @param cookie the cookie
 */
export const challengePacket = (
  salt: number,
  time: number,
  cookie: Uint8Array,
): Uint8Array => {
  const bytes = new Uint8Array(challengeSize)
  bytes[0] = PacketKind.challenge
  writeUint32(bytes, 1, protocolMagic)
  writeUint32(bytes, 5, salt)
  writeUint32(bytes, 9, time)
  bytes.set(cookie.subarray(0, cookieSize), 13)

  return bytes
}
