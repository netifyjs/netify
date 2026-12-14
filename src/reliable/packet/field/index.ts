/**
 * Where each field sits in a connect packet
 */
export const ConnectField = {
  /**
   * Protocol version
   */
  version: 5,
  /**
   * Client salt
   */
  salt: 6,
  /**
   * Flag bits
   */
  flags: 10,
  /**
   * Cookie timestamp in seconds
   */
  time: 11,
  /**
   * Cookie bytes
   */
  cookie: 15,
  /**
   * Client public key
   */
  key: 31,
  /**
   * Client's limits
   */
  terms: 63,
} as const
