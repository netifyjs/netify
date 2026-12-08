import {
  type KeyObject,
  createCipheriv,
  createDecipheriv,
  createSecretKey,
} from 'node:crypto'

/**
 * Seals and opens the frames one shard sends another
 * @class
 */
export class LinkCipher {
  /**
   * Bytes sealing adds to a frame
   */
  public static readonly overhead: number = 16

  /**
   * Bytes in a nonce
   */
  private static readonly nonceSize: number = 12

  /**
   * Shared by both ends of the connection
   */
  private readonly key: KeyObject

  /**
   * Frame counter for nonces
   */
  private readonly nonce: Buffer

  /**
   * Frames sealed or opened so far
   */
  private counter: bigint

  /**
   * Starts at frame zero
   * @param key 32 bytes both ends derived
   */
  public constructor(key: Uint8Array) {
    this.key = createSecretKey(key)
    this.nonce = Buffer.alloc(LinkCipher.nonceSize)
    this.counter = 0n
  }

  /**
   * Encrypts and tags a frame
   * @param bytes the frame
   * @param lead bytes that go in front of it, or null
   */
  public seal(bytes: Uint8Array, lead: Uint8Array | null = null): Uint8Array {
    const cipher = createCipheriv('aes-256-gcm', this.key, this.next())
    const front = lead === null ? null : cipher.update(lead)
    const sealed = cipher.update(bytes)
    cipher.final()

    return front === null
      ? Buffer.concat([sealed, cipher.getAuthTag()])
      : Buffer.concat([front, sealed, cipher.getAuthTag()])
  }

  /**
   * Decrypts the next frame, or null
   * @param bytes a sealed frame
   */
  public open(bytes: Uint8Array): Uint8Array | null {
    const size = bytes.length - LinkCipher.overhead
    if (size < 0) return null

    const decipher = createDecipheriv('aes-256-gcm', this.key, this.next())
    decipher.setAuthTag(bytes.subarray(size))
    const opened = decipher.update(bytes.subarray(0, size))
    try {
      decipher.final()
    } catch {
      return null
    }

    return opened
  }

  /**
   * The nonce for the next frame
   */
  private next(): Buffer {
    this.nonce.writeBigUInt64BE(this.counter, 4)
    this.counter += 1n

    return this.nonce
  }
}
