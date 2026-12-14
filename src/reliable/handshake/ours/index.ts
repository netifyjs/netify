import { protocolMagic } from '../../packet/index.ts'
import { readUint32 } from '../read/index.ts'

/**
 * Whether a packet starts with the magic number
 * @param bytes the packet
 */
export const isOurs = (bytes: Uint8Array): boolean => {
  return readUint32(bytes, 1) === protocolMagic
}
