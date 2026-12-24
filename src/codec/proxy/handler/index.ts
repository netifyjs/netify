import { ByteBuf } from '../../../buffer/index.ts'
import { AttributeKey } from '../../../channel/attribute/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../../channel/handler/inbound/index.ts'
import type { RuntimeTimeout } from '../../../runtime/types/index.ts'
import { DecoderError } from '../../../error/index.ts'
import type { ProxyAddress } from '../address/index.ts'
import type { ParsedProxyHeader } from '../parsed/index.ts'
import { ProxyTrustList } from '../trust/index.ts'
import { ProxyV1Parser } from '../v1/index.ts'
import { ProxyV2Parser } from '../v2/index.ts'

/**
 * Settings for ProxyProtocolHandler
 */
export type ProxyProtocolOptions = {
  /**
   * IPv4 or IPv6 addresses and CIDR ranges allowed to send PROXY headers
   */
  readonly trustedProxies: readonly string[]

  /**
   * Passes non-PROXY traffic through without failing, false by default
   */
  readonly optional?: boolean

  /**
   * Cap on header bytes including TLVs, 536 by default
   */
  readonly maxHeaderLength?: number

  /**
   * Milliseconds allowed for the PROXY header to finish, 5000 by default and 0 to disable
   */
  readonly headerTimeout?: number
}

/**
 * Result of inspecting the buffered prefix
 */
type SignatureMatch = 'v1' | 'v2' | 'pending' | 'none'

/**
 * Decodes one HAProxy PROXY v1 or v2 header from trusted peers and removes itself
 * @class
 */
export class ProxyProtocolHandler extends InboundHandlerAdapter {
  /**
   * Attribute key holding the parsed proxy address on the channel
   */
  public static readonly address: AttributeKey<ProxyAddress> =
    new AttributeKey<ProxyAddress>('proxyAddress')

  /**
   * Default header cap in bytes
   */
  public static readonly defaultMaxHeaderLength: number = 536

  /**
   * Default header timeout in milliseconds
   */
  public static readonly defaultHeaderTimeout: number = 5000

  /**
   * Longest timeout accepted by a JavaScript timer
   */
  private static readonly maxTimerMs: number = 0x7fffffff

  /**
   * PROXY v1 text parser
   */
  private readonly v1: ProxyV1Parser

  /**
   * PROXY v2 binary parser
   */
  private readonly v2: ProxyV2Parser

  /**
   * Compiled trusted proxy CIDR rules
   */
  private readonly trust: ProxyTrustList

  /**
   * Whether plain traffic without a PROXY header is passed through
   */
  private readonly optional: boolean

  /**
   * Maximum header size in bytes
   */
  private readonly maxHeaderLength: number

  /**
   * Milliseconds allowed for the header to arrive, or 0
   */
  private readonly headerTimeout: number

  /**
   * Active header deadline timer, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Bytes held across reads for the header, or null
   */
  private buffer: ByteBuf | null

  /**
   * Whether the peer failed trust or parsing
   */
  private rejected: boolean

  /**
   * Whether the header was handled and this handler left the pipeline
   */
  private finished: boolean

  /**
   * Validates trusted proxy rules and header limits
   * @param options proxy trust and parser settings
   */
  public constructor(options: ProxyProtocolOptions) {
    super()

    const reason = ProxyProtocolHandler.refusal(options)
    if (reason !== null) throw new RangeError(reason)

    const maxHeaderLength =
      options.maxHeaderLength ?? ProxyProtocolHandler.defaultMaxHeaderLength

    this.v1 = new ProxyV1Parser(maxHeaderLength)
    this.v2 = new ProxyV2Parser(maxHeaderLength)
    this.trust = new ProxyTrustList(options.trustedProxies)
    this.optional = options.optional ?? false
    this.maxHeaderLength = maxHeaderLength
    this.headerTimeout =
      options.headerTimeout ?? ProxyProtocolHandler.defaultHeaderTimeout
    this.timer = null
    this.buffer = null
    this.rejected = false
    this.finished = false
  }

  /**
   * Arms the header deadline if the channel is already active
   * @param context pipeline slot
   */
  public handlerAdded(context: HandlerContext): void {
    if (context.channel.isActive) this.armTimer(context)
  }

  /**
   * Cancels the header deadline on removal
   */
  public handlerRemoved(): void {
    this.cancelTimer()
  }

  /**
   * Rejects untrusted peers immediately in mandatory mode and starts the header timer
   * @param context pipeline slot
   */
  public override channelActive(context: HandlerContext): void {
    if (!this.optional && !this.isTrusted(context.channel.remoteAddress)) {
      this.fail(context, new DecoderError('Proxy is not trusted'))
      return
    }

    this.armTimer(context)
    context.fireChannelActive()
  }

  /**
   * Parses one PROXY header, stores the address and forwards trailing bytes
   * @param context pipeline slot
   * @param message inbound bytes
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (this.rejected || this.finished) return
    if (!(message instanceof ByteBuf)) {
      context.fireChannelRead(message)
      return
    }

    if (!this.optional && !this.isTrusted(context.channel.remoteAddress)) {
      this.fail(context, new DecoderError('Proxy is not trusted'))
      return
    }

    try {
      const remainder = this.cumulate(message)
      const input = this.buffer
      if (input?.isReadable() !== true) return

      const match = ProxyProtocolHandler.matchSignature(input)
      if (match === 'pending') return

      if (match === 'none') {
        if (this.optional) {
          this.passthrough(context, remainder)
          return
        }

        this.fail(context, new DecoderError('Proxy header is invalid'))
        return
      }

      if (!this.isTrusted(context.channel.remoteAddress)) {
        this.fail(context, new DecoderError('Proxy is not trusted'))
        return
      }

      const parsed =
        match === 'v1' ? this.v1.parse(input) : this.v2.parse(input)
      if (parsed === null) return

      this.complete(context, parsed, remainder)
    } catch (error) {
      const failure =
        error instanceof DecoderError
          ? error
          : new DecoderError('Proxy header is invalid', { cause: error })
      this.fail(context, failure)
    }
  }

  /**
   * Flushes pending optional bytes or drops partial header bytes on close
   * @param context pipeline slot
   */
  public override channelInactive(context: HandlerContext): void {
    this.cancelTimer()
    const held = this.buffer
    this.buffer = null
    if (this.optional && !this.rejected && held?.isReadable() === true) {
      context.fireChannelRead(held)
    }

    context.fireChannelInactive()
  }

  /**
   * Checks whether an IP address matches any configured trusted proxy
   * @param address peer IP address
   */
  public isTrusted(address: string): boolean {
    return this.trust.isTrusted(address)
  }

  /**
   * Validates options before constructing the handler
   * @param options caller settings
   */
  private static refusal(options: ProxyProtocolOptions): string | null {
    const maxLength =
      options.maxHeaderLength ?? ProxyProtocolHandler.defaultMaxHeaderLength
    if (!Number.isInteger(maxLength) || maxLength < ProxyV2Parser.fixedLength) {
      return 'Header limit is invalid'
    }

    const timeout =
      options.headerTimeout ?? ProxyProtocolHandler.defaultHeaderTimeout
    if (
      !Number.isFinite(timeout) ||
      timeout < 0 ||
      timeout > ProxyProtocolHandler.maxTimerMs
    ) {
      return 'Header timeout is invalid'
    }

    return null
  }

  /**
   * Appends incoming bytes to the header buffer up to maxHeaderLength, returning any uncopied remainder
   * @param chunk newly arrived bytes
   */
  private cumulate(chunk: ByteBuf): ByteBuf | null {
    const incoming = chunk.readableBytes
    if (incoming === 0) return null

    const held = this.buffer
    if (held === null) {
      this.buffer = chunk.sharesBacking ? chunk.copy() : chunk.detach()
      return null
    }

    const room = Math.max(0, this.maxHeaderLength - held.readableBytes)
    const take = Math.min(incoming, room)
    if (take > 0) {
      if (held.writerIndex + take > held.maxCapacity) {
        const size = held.readableBytes + take
        const grown = ByteBuf.allocate(
          size,
          Math.max(size, ByteBuf.defaultMaxCapacity),
        )
        grown.writeBytes(held, held.readerIndex, held.readableBytes)
        grown.writeBytes(chunk, chunk.readerIndex, take)
        this.buffer = grown
      } else {
        held.writeBytes(chunk, chunk.readerIndex, take)
      }

      chunk.skipBytes(take)
    }

    return chunk.isReadable() ? chunk : null
  }

  /**
   * Checks whether buffered bytes match PROXY v1, PROXY v2, a prefix or neither
   * @param input buffered bytes
   */
  private static matchSignature(input: ByteBuf): SignatureMatch {
    const readable = input.readableBytes
    const bytes = input.array
    const start = input.arrayOffset + input.readerIndex
    const v1 = ProxyV1Parser.signature
    const v2 = ProxyV2Parser.signature

    let v1Match = true
    const v1Check = Math.min(readable, v1.length)
    for (let index = 0; index < v1Check; index++) {
      if (bytes[start + index] !== v1[index]) {
        v1Match = false
        break
      }
    }

    if (v1Match) return readable >= v1.length ? 'v1' : 'pending'

    let v2Match = true
    const v2Check = Math.min(readable, v2.length)
    for (let index = 0; index < v2Check; index++) {
      if (bytes[start + index] !== v2[index]) {
        v2Match = false
        break
      }
    }

    if (v2Match) return readable >= v2.length ? 'v2' : 'pending'

    return 'none'
  }

  /**
   * Records the parsed address, removes this handler and forwards trailing bytes
   * @param context pipeline slot
   * @param parsed decoded header and byte length
   * @param remainder uncopied trailing bytes from the last chunk, or null
   */
  private complete(
    context: HandlerContext,
    parsed: ParsedProxyHeader,
    remainder: ByteBuf | null,
  ): void {
    this.cancelTimer()
    const input = this.buffer
    this.buffer = null
    this.finished = true

    context.channel.attributes.set<ProxyAddress>(
      ProxyProtocolHandler.address,
      parsed.address,
    )

    let trailing: ByteBuf | null = null
    if (input !== null) {
      input.skipBytes(parsed.length)
      if (input.isReadable()) trailing = input
    }

    context.pipeline.remove(context.name)
    if (trailing !== null) context.fireChannelRead(trailing)
    if (remainder?.isReadable() === true) {
      context.fireChannelRead(
        remainder.sharesBacking ? remainder.copy() : remainder.detach(),
      )
    }
  }

  /**
   * Removes this handler and forwards all buffered bytes in optional mode
   * @param context pipeline slot
   * @param remainder uncopied trailing bytes from the last chunk, or null
   */
  private passthrough(
    context: HandlerContext,
    remainder: ByteBuf | null,
  ): void {
    this.cancelTimer()
    const input = this.buffer
    this.buffer = null
    this.finished = true

    context.pipeline.remove(context.name)
    if (input?.isReadable() === true) context.fireChannelRead(input)
    if (remainder?.isReadable() === true) {
      context.fireChannelRead(
        remainder.sharesBacking ? remainder.copy() : remainder.detach(),
      )
    }
  }

  /**
   * Marks the peer rejected, reports the error and closes the channel
   * @param context pipeline slot
   * @param error decoder error to report
   */
  private fail(context: HandlerContext, error: DecoderError): void {
    this.cancelTimer()
    this.rejected = true
    this.buffer = null
    context.fireExceptionCaught(error)
    void context.close()
  }

  /**
   * Starts the header timeout if configured and not already running
   * @param context pipeline slot
   */
  private armTimer(context: HandlerContext): void {
    if (
      this.headerTimeout === 0 ||
      this.timer !== null ||
      this.finished ||
      this.rejected
    ) {
      return
    }

    this.timer = setTimeout((): void => {
      this.timer = null
      if (this.finished || this.rejected) return

      this.fail(context, new DecoderError('Proxy header timed out'))
    }, this.headerTimeout)
    this.timer.unref()
  }

  /**
   * Clears any pending header deadline timer
   */
  private cancelTimer(): void {
    if (this.timer === null) return

    clearTimeout(this.timer)
    this.timer = null
  }
}
