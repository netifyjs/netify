/**
 * Why a server turned a client away
 */
export const RefuseReason = {
  /**
   * Protocol versions differ
   */
  version: 1,
  /**
   * Lane settings differ
   */
  lanes: 2,
  /**
   * No room for another peer
   */
  full: 3,
  /**
   * One end encrypts and the other doesn't
   */
  encryption: 4,
  /**
   * The client's public key can't be used
   */
  key: 5,
} as const
