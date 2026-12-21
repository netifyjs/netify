import type { ByteBuf } from '../../../buffer/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import type { Outcome } from '../../../channel/handler/index.ts'
import { InboundHandlerAdapter } from '../../../channel/handler/inbound/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import type { LinkCipher } from '../../cipher/index.ts'
import { LinkHandshake, type LinkHello } from '../../handshake/index.ts'
import { LinkFormat } from '../format/index.ts'
import type { LinkGate } from '../gate/index.ts'

/**
 * Passes frames from other shards to the link
 * @class
 */
export class ShardReceiver extends InboundHandlerAdapter<ByteBuf> {
  /**
   * Receives decoded frames from a trusted dialler
   */
  private readonly onFrame: (kind: number, body: Uint8Array) => void

  /**
   * Checks diallers' secrets, or null
   */
  private readonly handshake: LinkHandshake | null

  /**
   * Milliseconds the dialler gets to prove itself
   */
  private readonly timeout: number

  /**
   * Whether frames get sealed
   */
  private readonly sealed: boolean

  /**
   * Called on a refused connection
   */
  private readonly refused: () => void

  /**
   * Caps untrusted connections and widens frames on trust
   */
  private readonly gate: LinkGate

  /**
   * Opens the dialler's frames, or null
   */
  private cipher: LinkCipher | null

  /**
   * Dialler's hello, or null
   */
  private hello: LinkHello | null

  /**
   * Nonce this side answered with, or null
   */
  private answered: Uint8Array | null

  /**
   * Whether the dialler is trusted
   */
  private trusted: boolean

  /**
   * Handshake deadline, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Whether the gate counts this connection
   */
  private counted: boolean

  /**
   * Remote address recorded on activation
   */
  private remote: string

  /**
   * Whether the dialler has been refused and closed
   */
  private closed: boolean

  /**
   * Guards one incoming connection
   * @param onFrame where trusted frames go
   * @param handshake checks the secret, or null
   * @param timeout milliseconds the dialler gets
   * @param sealed whether to seal frames
   * @param refused called on refusal
   * @param gate caps untrusted connections
   */
  public constructor(
    onFrame: (kind: number, body: Uint8Array) => void,
    handshake: LinkHandshake | null,
    timeout: number,
    sealed: boolean,
    refused: () => void,
    gate: LinkGate,
  ) {
    super()

    this.onFrame = onFrame
    this.handshake = handshake
    this.timeout = timeout
    this.sealed = sealed
    this.refused = refused
    this.gate = gate
    this.cipher = null
    this.hello = null
    this.answered = null
    this.trusted = false
    this.timer = null
    this.counted = false
    this.remote = ''
    this.closed = false
  }

  /**
   * Starts the handshake clock, or turns the dialler away if too many are waiting
   * @param context the new connection
   */
  public override channelActive(context: HandlerContext): Outcome {
    this.remote = context.channel.remoteAddress
    if (!this.gate.enter(this.remote)) {
      this.refuse(context, 'Link was refused')
      return
    }

    this.counted = true
    this.timer = setTimeout((): void => {
      this.refuse(context, 'Link was refused')
    }, this.timeout)
    this.timer.unref()

    context.fireChannelActive()
  }

  /**
   * Stops the clock
   * @param context the closed connection
   */
  public override channelInactive(context: HandlerContext): Outcome {
    this.settle()
    context.fireChannelInactive()
  }

  /**
   * Passes on messages from a trusted dialler
   * @param context the connection
   * @param frame incoming bytes
   */
  public override channelRead(context: HandlerContext, frame: ByteBuf): void {
    if (this.closed) return

    const bytes = frame.toUint8Array()
    if (!this.trusted) {
      this.greet(context, bytes)
      return
    }

    const opened = this.cipher === null ? bytes : this.cipher.open(bytes)
    const kind = opened?.[0]
    if (opened === null || kind === undefined) {
      this.refuse(context, 'Link was refused')
      return
    }

    this.onFrame(kind, opened.subarray(1))
  }

  /**
   * Reads the next handshake frame
   * @param context the connection
   * @param bytes the frame
   */
  private greet(context: HandlerContext, bytes: Uint8Array): void {
    const handshake = this.handshake

    if (this.hello === null || this.answered === null) {
      const hello = LinkHandshake.readHello(bytes)
      if (hello === null) {
        this.refuse(context, 'Link version does not match')
        return
      }

      if (!LinkFormat.own().reads(hello.format)) {
        this.refuse(context, LinkHandshake.foreign)
        return
      }

      if (handshake === null) {
        context.writeAndFlush(LinkHandshake.welcome(hello.version))
        this.trust(context)
        return
      }

      this.hello = hello
      this.answered = LinkHandshake.nonce()
      context.writeAndFlush(handshake.challenge(hello, this.answered))
      return
    }

    if (handshake?.accepts(bytes, this.hello, this.answered) !== true) {
      this.refuse(context, 'Secret does not match')
      return
    }

    if (this.sealed) {
      const hello = this.hello
      this.cipher = handshake.cipher(
        hello.version,
        hello.dialled,
        this.answered,
      )
    }

    this.trust(context)
  }

  /**
   * Takes the dialler in and lets its full sized frames through
   * @param context the connection
   */
  private trust(context: HandlerContext): void {
    this.trusted = true
    this.settle()
    this.gate.widen(context.pipeline)
  }

  /**
   * Tells a dialler why it's turned away and hangs up
   * @param context the connection
   * @param reason what the dialler is told
   */
  private refuse(context: HandlerContext, reason: string): void {
    if (this.closed) return

    this.closed = true
    this.settle()
    this.refused()
    context.writeAndFlush(LinkHandshake.refusal(reason))
    void context.close()
  }

  /**
   * Clears the handshake clock and stops counting the connection
   */
  private settle(): void {
    if (this.counted) this.gate.leave(this.remote)
    this.counted = false
    if (this.timer === null) return

    clearTimeout(this.timer)
    this.timer = null
  }
}
