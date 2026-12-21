import type { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../../channel/handler/inbound/index.ts'
import type { LinkCipher } from '../../cipher/index.ts'
import { LinkHandshake, type LinkChallenge } from '../../handshake/index.ts'
import type { LinkAgreement } from '../agreement/index.ts'
import { LinkFormat } from '../format/index.ts'

/**
 * Dialler side of the shard handshake
 * @class
 */
export class ShardDialler extends InboundHandlerAdapter<ByteBuf> {
  /**
   * Signs and checks proofs, or null
   */
  private readonly handshake: LinkHandshake | null

  /**
   * Whether frames are sealed after the handshake
   */
  private readonly sealed: boolean

  /**
   * Called with the version and cipher once the other shard is trusted
   */
  private readonly ready: (agreement: LinkAgreement) => void

  /**
   * Called with the reason if the other shard can't be used
   */
  private readonly failed: (reason: string) => void

  /**
   * Dialler nonce
   */
  private readonly dialled: Uint8Array

  /**
   * Set once the other shard has proved itself
   */
  private trusted: boolean

  /**
   * Picks a nonce
   * @param handshake signs and checks proofs, or null
   * @param sealed whether frames are sealed after the handshake
   * @param ready called with the version and cipher once the other shard is trusted
   * @param failed called with the reason if it can't be used
   */
  public constructor(
    handshake: LinkHandshake | null,
    sealed: boolean,
    ready: (agreement: LinkAgreement) => void,
    failed: (reason: string) => void,
  ) {
    super()

    this.handshake = handshake
    this.sealed = sealed
    this.ready = ready
    this.failed = failed
    this.dialled = LinkHandshake.nonce()
    this.trusted = false
  }

  /**
   * The frame that opens the handshake
   */
  public get hello(): Uint8Array {
    return LinkHandshake.hello(this.dialled, LinkFormat.own().code)
  }

  /**
   * Checks the listener's answer and sends this side's proof
   * @param context the connection
   * @param frame the listener's answer
   */
  public override channelRead(context: HandlerContext, frame: ByteBuf): void {
    const bytes = frame.toUint8Array()
    const refusal = LinkHandshake.readRefusal(bytes)
    if (refusal !== null) {
      this.failed(refusal)
      return
    }

    if (this.trusted) return

    const agreement = this.answer(context, bytes)
    if (agreement === null) {
      this.failed('Secret does not match')
      return
    }

    this.trusted = true
    this.ready(agreement)
  }

  /**
   * Proves this shard if asked, giving what was agreed or null
   * @param context the connection
   * @param bytes the listener's answer
   */
  private answer(
    context: HandlerContext,
    bytes: Uint8Array,
  ): LinkAgreement | null {
    const handshake = this.handshake
    const welcomed = LinkHandshake.readWelcome(bytes)
    if (handshake === null) {
      return welcomed === null ? null : { version: welcomed, cipher: null }
    }

    if (welcomed !== null) return null

    const challenge = handshake.readChallenge(bytes, this.dialled)
    if (challenge === null) return null

    context.writeAndFlush(handshake.proof(this.dialled, challenge))
    return {
      version: challenge.version,
      cipher: this.sealed ? this.cipherFor(handshake, challenge) : null,
    }
  }

  /**
   * Frame cipher for a checked challenge
   * @param handshake signs the key
   * @param challenge the listener's nonce and version
   */
  private cipherFor(
    handshake: LinkHandshake,
    challenge: LinkChallenge,
  ): LinkCipher {
    return handshake.cipher(challenge.version, this.dialled, challenge.answered)
  }
}
