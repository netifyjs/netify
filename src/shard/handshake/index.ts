import { LinkCipher } from '../cipher/index.ts'

/**
 * Proves both ends of a shard connection hold the same secret
 * @class
 */
export class LinkHandshake {
  /**
   * Bytes in a nonce
   */
  public static readonly nonceSize: number = 32

  /**
   * Bytes in a proof
   */
  private static readonly proofSize: number = 32

  /**
   * First byte of the dialler's opening frame
   */
  private static readonly helloTag: number = 1

  /**
   * First byte of the listener's answer
   */
  private static readonly challengeTag: number = 2

  /**
   * First byte of the dialler's proof
   */
  private static readonly proofTag: number = 3

  /**
   * What both shards were given
   */
  private readonly secret: Uint8Array

  /**
   * Keeps the secret
   * @param secret what both shards were given
   */
  public constructor(secret: string | Uint8Array) {
    this.secret =
      typeof secret === 'string' ? new TextEncoder().encode(secret) : secret
  }

  /**
   * Fresh random bytes for one connection
   */
  public static nonce(): Uint8Array {
    return crypto.getRandomValues(new Uint8Array(LinkHandshake.nonceSize))
  }

  /**
   * The dialler's opening frame
   * @param dialled the dialler's nonce
   */
  public hello(dialled: Uint8Array): Uint8Array {
    return Buffer.concat([Uint8Array.of(LinkHandshake.helloTag), dialled])
  }

  /**
   * The dialler's nonce from its opening frame, or null
   * @param frame what the dialler sent
   */
  public readHello(frame: Uint8Array): Uint8Array | null {
    if (frame.length !== 1 + LinkHandshake.nonceSize) return null
    if (frame[0] !== LinkHandshake.helloTag) return null

    return frame.slice(1)
  }

  /**
   * The listener's answer
   * @param dialled the dialler's nonce
   * @param answered the listener's nonce
   */
  public challenge(dialled: Uint8Array, answered: Uint8Array): Uint8Array {
    return Buffer.concat([
      Uint8Array.of(LinkHandshake.challengeTag),
      answered,
      this.sign('listener', dialled, answered),
    ])
  }

  /**
   * The listener's nonce, or null
   * @param frame what the listener sent
   * @param dialled the dialler's nonce
   */
  public readChallenge(
    frame: Uint8Array,
    dialled: Uint8Array,
  ): Uint8Array | null {
    const size = 1 + LinkHandshake.nonceSize + LinkHandshake.proofSize
    if (frame.length !== size) return null
    if (frame[0] !== LinkHandshake.challengeTag) return null

    const answered = frame.slice(1, 1 + LinkHandshake.nonceSize)
    const proof = frame.subarray(1 + LinkHandshake.nonceSize)
    const expected = this.sign('listener', dialled, answered)
    return crypto.timingSafeEqual(proof, expected) ? answered : null
  }

  /**
   * The dialler's proof that it holds the secret
   * @param dialled the dialler's nonce
   * @param answered the listener's nonce
   */
  public proof(dialled: Uint8Array, answered: Uint8Array): Uint8Array {
    return Buffer.concat([
      Uint8Array.of(LinkHandshake.proofTag),
      this.sign('dialler', dialled, answered),
    ])
  }

  /**
   * Whether the dialler's proof checks out
   * @param frame what the dialler sent
   * @param dialled the dialler's nonce
   * @param answered the listener's nonce
   */
  public accepts(
    frame: Uint8Array,
    dialled: Uint8Array,
    answered: Uint8Array,
  ): boolean {
    if (frame.length !== 1 + LinkHandshake.proofSize) return false
    if (frame[0] !== LinkHandshake.proofTag) return false

    const expected = this.sign('dialler', dialled, answered)
    return crypto.timingSafeEqual(frame.subarray(1), expected)
  }

  /**
   * Frame cipher for after the handshake
   * @param dialled the dialler's nonce
   * @param answered the listener's nonce
   */
  public cipher(dialled: Uint8Array, answered: Uint8Array): LinkCipher {
    const key = this.sign('frames', dialled, answered)

    return new LinkCipher(key)
  }

  /**
   * Signs both nonces for one purpose
   * @param side what the result is for
   * @param dialled the dialler's nonce
   * @param answered the listener's nonce
   */
  private sign(
    side: string,
    dialled: Uint8Array,
    answered: Uint8Array,
  ): Uint8Array {
    return new Bun.CryptoHasher('sha256', this.secret)
      .update(`netify:link:${side}`)
      .update(dialled)
      .update(answered)
      .digest()
  }
}
