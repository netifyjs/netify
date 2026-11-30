import type { Terms } from '../terms/index.ts'
import {
  ConnectField,
  PacketKind,
  RefuseReason,
  acceptSize,
  acceptTerms,
  challengeSize,
  connectSize,
  cookieSize,
  dataHeaderSize,
  encryptFlag,
  keySize,
  protocolMagic,
  protocolVersion,
  refuseSize,
} from '../packet/index.ts'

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

/**
 * What a turned away client is told
 * @param reason the reason byte from a refuse packet
 */
export const refusalMessage = (reason: number): string => {
  switch (reason) {
    case RefuseReason.version:
      return 'Protocol version does not match'
    case RefuseReason.lanes:
      return 'Lanes do not match'
    case RefuseReason.full:
      return 'Server is full'
    case RefuseReason.encryption:
      return 'Encryption does not match'
    case RefuseReason.key:
      return 'Key was refused'
    default:
      return 'Connection was refused'
  }
}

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

/**
 * Whether a packet starts with the magic number
 * @param bytes the packet
 */
export const isOurs = (bytes: Uint8Array): boolean => {
  return readUint32(bytes, 1) === protocolMagic
}

/**
 * Reads a big endian 32 bit number
 * @param bytes where to read
 * @param offset where it starts
 */
export const readUint32 = (bytes: Uint8Array, offset: number): number => {
  return (
    (((bytes[offset] ?? 0) << 24) |
      ((bytes[offset + 1] ?? 0) << 16) |
      ((bytes[offset + 2] ?? 0) << 8) |
      (bytes[offset + 3] ?? 0)) >>>
    0
  )
}

/**
 * Writes a big endian 32 bit number
 * @param bytes where to write
 * @param offset where it starts
 * @param value the number
 */
export const writeUint32 = (
  bytes: Uint8Array,
  offset: number,
  value: number,
): void => {
  bytes[offset] = value >>> 24
  bytes[offset + 1] = (value >>> 16) & 0xff
  bytes[offset + 2] = (value >>> 8) & 0xff
  bytes[offset + 3] = value & 0xff
}
