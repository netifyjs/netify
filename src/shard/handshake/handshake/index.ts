import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import { timingSafeEqual } from 'node:crypto'

import { Runtime } from '../../../runtime/index.ts'
import { LinkCipher } from '../../cipher/index.ts'
import type { LinkChallenge } from '../challenge/index.ts'
import type { LinkHello } from '../hello/index.ts'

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
   * Oldest link protocol this build speaks
   */
  public static readonly minVersion: number = 5

  /**
   * Newest link protocol this build speaks
   */
  public static readonly maxVersion: number = 6

  /**
   * Why a dialler on another runtime is turned away
   */
  public static readonly foreign: string = 'Link format does not match'

  /**
   * Low bits of the newest version in a hello, with the format above them
   */
  private static readonly versionMask: number = 0x0f

  /**
   * Why a dialler was turned away, by the byte that says so
   */
  private static readonly reasons: readonly string[] = [
    'Link was refused',
    'Link version does not match',
    'Secret does not match',
    LinkHandshake.foreign,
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
   * @param format how the dialler serialises values
   */
  public static hello(dialled: Uint8Array, format: number): Uint8Array {
    return Buffer.concat([
      Uint8Array.of(
        LinkHandshake.helloTag,
        LinkHandshake.minVersion,
        (format << 4) | LinkHandshake.maxVersion,
      ),
      dialled,
    ])
  }

  /**
   * The dialler's nonce and the version both speak, or null
   * @param frame what the dialler sent
   */
  public static readHello(frame: Uint8Array): LinkHello | null {
    if (frame.length !== 3 + LinkHandshake.nonceSize) return null
    if (frame[0] !== LinkHandshake.helloTag) return null

    const newest = frame[2] ?? 0
    const version = LinkHandshake.agree(
      frame[1] ?? 0,
      newest & LinkHandshake.versionMask,
    )
    if (version === null) return null

    return {
      dialled: RuntimeBytesHelper.copyOf(frame, 3),
      version,
      format: newest >>> 4,
    }
  }

  /**
   * Newest version inside both ranges, or null
   * @param min oldest the other side speaks
   * @param max newest the other side speaks
   */
  public static agree(min: number, max: number): number | null {
    const version = Math.min(max, LinkHandshake.maxVersion)
    if (version < Math.max(min, LinkHandshake.minVersion)) return null

    return version
  }

  /**
   * An answer that asks for no proof
   * @param version the one picked
   */
  public static welcome(version: number): Uint8Array {
    return Uint8Array.of(LinkHandshake.welcomeTag, version)
  }

  /**
   * Version in a welcome this side speaks, or null
   * @param frame what the listener sent
   */
  public static readWelcome(frame: Uint8Array): number | null {
    if (frame.length !== 2 || frame[0] !== LinkHandshake.welcomeTag) return null

    return LinkHandshake.speaks(frame[1] ?? 0) ? (frame[1] ?? 0) : null
  }

  /**
   * Whether this build speaks a version
   * @param version the one picked
   */
  private static speaks(version: number): boolean {
    return (
      version >= LinkHandshake.minVersion && version <= LinkHandshake.maxVersion
    )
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
   * @param hello the dialler's nonce and the agreed version
   * @param answered the listener's nonce
   */
  public challenge(hello: LinkHello, answered: Uint8Array): Uint8Array {
    return Buffer.concat([
      Uint8Array.of(LinkHandshake.challengeTag, hello.version),
      answered,
      this.sign('listener', hello.version, hello.dialled, answered),
    ])
  }

  /**
   * The listener's nonce and version, or null
   * @param frame what the listener sent
   * @param dialled the dialler's nonce
   */
  public readChallenge(
    frame: Uint8Array,
    dialled: Uint8Array,
  ): LinkChallenge | null {
    const size = 2 + LinkHandshake.nonceSize + LinkHandshake.proofSize
    if (frame.length !== size) return null
    if (frame[0] !== LinkHandshake.challengeTag) return null

    const version = frame[1] ?? 0
    if (!LinkHandshake.speaks(version)) return null

    const answered = RuntimeBytesHelper.copyOf(
      frame,
      2,
      2 + LinkHandshake.nonceSize,
    )
    const proof = frame.subarray(2 + LinkHandshake.nonceSize)
    const expected = this.sign('listener', version, dialled, answered)
    if (!timingSafeEqual(proof, expected)) return null

    return { answered, version }
  }

  /**
   * The dialler's proof that it holds the secret
   * @param dialled the dialler's nonce
   * @param challenge the listener's nonce and version
   */
  public proof(dialled: Uint8Array, challenge: LinkChallenge): Uint8Array {
    return Buffer.concat([
      Uint8Array.of(LinkHandshake.proofTag),
      this.sign('dialler', challenge.version, dialled, challenge.answered),
    ])
  }

  /**
   * Whether the dialler's proof checks out
   * @param frame what the dialler sent
   * @param hello the dialler's nonce and the agreed version
   * @param answered the listener's nonce
   */
  public accepts(
    frame: Uint8Array,
    hello: LinkHello,
    answered: Uint8Array,
  ): boolean {
    if (frame.length !== 1 + LinkHandshake.proofSize) return false
    if (frame[0] !== LinkHandshake.proofTag) return false

    const expected = this.sign(
      'dialler',
      hello.version,
      hello.dialled,
      answered,
    )
    return timingSafeEqual(frame.subarray(1), expected)
  }

  /**
   * Frame cipher for after the handshake
   * @param version the agreed version
   * @param dialled the dialler's nonce
   * @param answered the listener's nonce
   */
  public cipher(
    version: number,
    dialled: Uint8Array,
    answered: Uint8Array,
  ): LinkCipher {
    const key = this.sign('frames', version, dialled, answered)

    return new LinkCipher(key)
  }

  /**
   * Signs the version and both nonces for one purpose
   * @param side what the result is for
   * @param version the agreed version
   * @param dialled the dialler's nonce
   * @param answered the listener's nonce
   */
  private sign(
    side: string,
    version: number,
    dialled: Uint8Array,
    answered: Uint8Array,
  ): Uint8Array {
    return Runtime.current.hmacSha256(this.secret, [
      `netify:link:${side}:${String(version)}`,
      dialled,
      answered,
    ])
  }
}
