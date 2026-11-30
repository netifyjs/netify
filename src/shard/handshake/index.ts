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
   * First byte of a frame that turns the dialler away
   */
  private static readonly refusalTag: number = 4

  /**
   * First byte of an answer that asks for no proof
   */
  private static readonly welcomeTag: number = 5

  /**
   * Link protocol version sent in every hello
   */
  private static readonly version: number = 2

  /**
   * Why a dialler was turned away, by the byte that says so
   */
  private static readonly reasons: readonly string[] = [
    'Link was refused',
    'Link version does not match',
    'Secret does not match',
  ]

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
  public static hello(dialled: Uint8Array): Uint8Array {
    return Buffer.concat([
      Uint8Array.of(LinkHandshake.helloTag, LinkHandshake.version),
      dialled,
    ])
  }

  /**
   * The dialler's nonce from a hello in this version, or null
   * @param frame what the dialler sent
   */
  public static readHello(frame: Uint8Array): Uint8Array | null {
    if (frame.length !== 2 + LinkHandshake.nonceSize) return null
    if (frame[0] !== LinkHandshake.helloTag) return null
    if (frame[1] !== LinkHandshake.version) return null

    return frame.slice(2)
  }

  /**
   * An answer that asks for no proof
   */
  public static welcome(): Uint8Array {
    return Uint8Array.of(LinkHandshake.welcomeTag)
  }

  /**
   * Whether a frame is the listener asking for no proof
   * @param frame what the listener sent
   */
  public static isWelcome(frame: Uint8Array): boolean {
    return frame.length === 1 && frame[0] === LinkHandshake.welcomeTag
  }

  /**
   * A frame that turns the dialler away
   * @param reason why it's turned away
   */
  public static refusal(reason: string): Uint8Array {
    const code = Math.max(0, LinkHandshake.reasons.indexOf(reason))

    return Uint8Array.of(LinkHandshake.refusalTag, code)
  }

  /**
   * Why the listener turned the dialler away, or null
   * @param frame what the listener sent
   */
  public static readRefusal(frame: Uint8Array): string | null {
    if (frame.length !== 2 || frame[0] !== LinkHandshake.refusalTag) return null

    return LinkHandshake.reasons[frame[1] ?? 0] ?? 'Link was refused'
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
