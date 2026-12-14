import { RefuseReason } from '../../packet/index.ts'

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
