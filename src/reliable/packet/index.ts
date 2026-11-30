/**
 * First byte of every packet, says what kind it is
 */
export const PacketKind = {
  /**
   * Client asking to connect
   */
  connect: 1,
  /**
   * Server saying yes
   */
  accept: 2,
  /**
   * Messages and acks
   */
  data: 3,
  /**
   * Either side hanging up
   */
  disconnect: 4,
  /**
   * Server asking the client to prove its address
   */
  challenge: 5,
  /**
   * Server refusing a client
   */
  refuse: 6,
} as const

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

/**
 * Marks packets as ours, 'NTFY'
 */
export const protocolMagic = 0x4e544659

/**
 * Bumped on any layout change
 */
export const protocolVersion = 2

/**
 * Size connect packets are padded to
 */
export const connectSize = 80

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

/**
 * Connect flag for a client that wants encryption
 */
export const encryptFlag = 1

/**
 * Bytes in a connect cookie
 */
export const cookieSize = 16

/**
 * Bytes in an X25519 public key
 */
export const keySize = 32

/**
 * Kind, magic, salt, time and cookie
 */
export const challengeSize = 29

/**
 * Kind, magic, salt, session, terms and maybe a key
 */
export const acceptSize = 25

/**
 * Offset of the server's terms in an accept
 */
export const acceptTerms = 13

/**
 * Kind, magic, salt and reason
 */
export const refuseSize = 10

/**
 * Kind, session, sequence, ack and ack bits
 */
export const dataHeaderSize = 13

/**
 * Lane byte, id, fragment index and count, and a length of up to three bytes
 */
export const messageHeaderSize = 8

/**
 * Kind bit for valid ack fields
 */
export const ackFlag = 0x80

/**
 * Lane bit for a fragment
 */
export const fragmentFlag = 0x80

/**
 * Whether sequence a comes after b, allowing for the 16 bit wrap
 * @param a the sequence to test
 * @param b the one to compare against
 */
export const isNewer = (a: number, b: number): boolean => {
  const distance = (a - b) & 0xffff

  return distance !== 0 && distance < 0x8000
}
