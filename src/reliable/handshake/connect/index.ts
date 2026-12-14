import type { Terms } from '../../terms/index.ts'
import {
  ConnectField,
  PacketKind,
  connectSize,
  encryptFlag,
  protocolMagic,
  protocolVersion,
} from '../../packet/index.ts'
import { writeUint32 } from '../write/index.ts'

/**
 * A padded connect packet
 * @param salt the client's random number
 * @param time cookie timestamp, 0 without one
 * @param cookie the server's cookie, or null
 * @param publicKey client key, or null
 * @param terms limits to offer
 */
export const connectPacket = (
  salt: number,
  time: number,
  cookie: Uint8Array | null,
  publicKey: Uint8Array | null,
  terms: Terms,
): Uint8Array => {
  const bytes = new Uint8Array(connectSize)
  bytes[0] = PacketKind.connect
  writeUint32(bytes, 1, protocolMagic)
  bytes[ConnectField.version] = protocolVersion
  terms.write(bytes, ConnectField.terms)
  writeUint32(bytes, ConnectField.salt, salt)
  bytes[ConnectField.flags] = publicKey === null ? 0 : encryptFlag
  writeUint32(bytes, ConnectField.time, time)
  if (cookie !== null) bytes.set(cookie, ConnectField.cookie)
  if (publicKey !== null) bytes.set(publicKey, ConnectField.key)

  return bytes
}
