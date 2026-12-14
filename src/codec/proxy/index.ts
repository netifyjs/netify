import { isIPv4, isIPv6 } from 'node:net'

import { ByteBuf } from '../../buffer/index.ts'
import { AttributeKey } from '../../channel/attribute/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import type { RuntimeTimeout } from '../../runtime/types/index.ts'
import { DecoderError } from '../error/index.ts'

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
 * Peer addresses extracted from a PROXY v1 or v2 header
 */
export type ProxyAddress = {
  /**
   * Client IP address, or empty for local checks
   */
  readonly sourceAddress: string

  /**
   * Client port, or 0 for local checks
   */
  readonly sourcePort: number

  /**
   * Proxy destination IP address, or empty for local checks
   */
  readonly destinationAddress: string

  /**
   * Proxy destination port, or 0 for local checks
   */
  readonly destinationPort: number

  /**
   * Protocol version that carried the header
   */
  readonly version: 1 | 2

  /**
   * True for v1 UNKNOWN and v2 LOCAL commands
   */
  readonly local: boolean
}

/**
 * Parsed IPv4 CIDR rule
 */
type IPv4Rule = {
  /**
   * Network bits after applying the mask
   */
  readonly network: number

  /**
   * Prefix bitmask
   */
  readonly mask: number
}

/**
 * Parsed IPv6 CIDR rule
 */
type IPv6Rule = {
  /**
   * Network bits after applying the mask
   */
  readonly network: bigint

  /**
   * Prefix bitmask
   */
  readonly mask: bigint
}

/**
 * Result of inspecting the buffered prefix
 */
type SignatureMatch = 'v1' | 'v2' | 'pending' | 'none'

/**
 * Parsed header and its byte length
 */
type ParsedHeader = {
  /**
   * Extracted addresses
   */
  readonly address: ProxyAddress

  /**
   * Bytes consumed by the header
   */
  readonly length: number
}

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
   * Longest legal PROXY v1 line including CRLF
   */
  private static readonly maxV1Length: number = 107

  /**
   * Fixed PROXY v2 prefix size before address bytes and TLVs
   */
  private static readonly v2FixedLength: number = 16

  /**
   * PROXY v1 magic bytes
   */
  private static readonly v1Signature: Uint8Array = Uint8Array.of(
    0x50,
    0x52,
    0x4f,
    0x58,
    0x59,
    0x20,
  )

  /**
   * PROXY v2 12-byte binary signature
   */
  private static readonly v2Signature: Uint8Array = Uint8Array.of(
    0x0d,
    0x0a,
    0x0d,
    0x0a,
    0x00,
    0x0d,
    0x0a,
    0x51,
    0x55,
    0x49,
    0x54,
    0x0a,
  )

  /**
   * Decimal port syntax without leading zeros
   */
  private static readonly portPattern: RegExp = /^(0|[1-9][0-9]{0,4})$/

  /**
   * Shared ASCII decoder for v1 headers
   */
  private static readonly asciiDecoder: TextDecoder = new TextDecoder('ascii')

  /**
   * Shared UTF-8 decoder for v2 Unix socket paths
   */
  private static readonly utf8Decoder: TextDecoder = new TextDecoder('utf-8')

  /**
   * Full 128-bit mask for IPv6 CIDR calculations
   */
  private static readonly ipv6AllBits: bigint = (1n << 128n) - 1n

  /**
   * Trusted IPv4 addresses and ranges
   */
  private readonly ipv4Rules: readonly IPv4Rule[]

  /**
   * Trusted IPv6 addresses and ranges
   */
  private readonly ipv6Rules: readonly IPv6Rule[]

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

    const ipv4Rules: IPv4Rule[] = []
    const ipv6Rules: IPv6Rule[] = []
    for (const entry of options.trustedProxies) {
      ProxyProtocolHandler.parseRule(entry, ipv4Rules, ipv6Rules)
    }

    this.ipv4Rules = ipv4Rules
    this.ipv6Rules = ipv6Rules
    this.optional = options.optional ?? false
    this.maxHeaderLength =
      options.maxHeaderLength ?? ProxyProtocolHandler.defaultMaxHeaderLength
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

      const parsed = match === 'v1' ? this.parseV1(input) : this.parseV2(input)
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
    if (this.ipv4Rules.length === 0 && this.ipv6Rules.length === 0) return false

    const plain = ProxyProtocolHandler.stripZone(address)
    if (isIPv4(plain)) {
      const value = ProxyProtocolHandler.ipv4ToInt(plain)
      return this.matchesIPv4(value)
    }

    if (!isIPv6(plain)) return false

    const value = ProxyProtocolHandler.ipv6ToBigInt(plain)
    if (this.matchesIPv6(value)) return true

    if (value >> 32n === 0xffffn) {
      return this.matchesIPv4(Number(value & 0xffffffffn))
    }

    return false
  }

  /**
   * Validates options before constructing the handler
   * @param options caller settings
   */
  private static refusal(options: ProxyProtocolOptions): string | null {
    const maxLength =
      options.maxHeaderLength ?? ProxyProtocolHandler.defaultMaxHeaderLength
    if (
      !Number.isInteger(maxLength) ||
      maxLength < ProxyProtocolHandler.v2FixedLength
    ) {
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
   * Parses one IP or CIDR entry into the rule lists
   * @param entry address or CIDR string
   * @param ipv4Rules target IPv4 rule list
   * @param ipv6Rules target IPv6 rule list
   */
  private static parseRule(
    entry: string,
    ipv4Rules: IPv4Rule[],
    ipv6Rules: IPv6Rule[],
  ): void {
    const slash = entry.indexOf('/')
    const rawAddress = slash === -1 ? entry : entry.slice(0, slash)
    const rawPrefix = slash === -1 ? null : entry.slice(slash + 1)
    const plain = ProxyProtocolHandler.stripZone(rawAddress)

    if (isIPv4(plain)) {
      const prefix =
        rawPrefix === null
          ? 32
          : ProxyProtocolHandler.parsePrefix(rawPrefix, 32)
      const mask = prefix === 0 ? 0 : (0xffffffff << (32 - prefix)) >>> 0
      const network = (ProxyProtocolHandler.ipv4ToInt(plain) & mask) >>> 0
      ipv4Rules.push({ network, mask })
      return
    }

    if (isIPv6(plain)) {
      const prefix =
        rawPrefix === null
          ? 128
          : ProxyProtocolHandler.parsePrefix(rawPrefix, 128)
      const mask =
        prefix === 0
          ? 0n
          : ProxyProtocolHandler.ipv6AllBits ^
            ((1n << BigInt(128 - prefix)) - 1n)
      const address = ProxyProtocolHandler.ipv6ToBigInt(plain)
      const network = address & mask
      ipv6Rules.push({ network, mask })

      if (address >> 32n === 0xffffn && prefix >= 96) {
        const ipv4Prefix = prefix - 96
        const ipv4Mask =
          ipv4Prefix === 0 ? 0 : (0xffffffff << (32 - ipv4Prefix)) >>> 0
        const ipv4Network = (Number(address & 0xffffffffn) & ipv4Mask) >>> 0
        ipv4Rules.push({ network: ipv4Network, mask: ipv4Mask })
      }

      return
    }

    throw new RangeError('Trusted proxy is invalid')
  }

  /**
   * Parses a CIDR prefix length within bounds
   * @param text prefix digits
   * @param maxBits 32 for IPv4 or 128 for IPv6
   */
  private static parsePrefix(text: string, maxBits: number): number {
    if (!/^(0|[1-9][0-9]*)$/.test(text)) {
      throw new RangeError('Trusted proxy is invalid')
    }

    const prefix = Number(text)
    if (!Number.isInteger(prefix) || prefix < 0 || prefix > maxBits) {
      throw new RangeError('Trusted proxy is invalid')
    }

    return prefix
  }

  /**
   * Removes an IPv6 zone identifier and lowercases the address
   * @param address raw IP text
   */
  private static stripZone(address: string): string {
    const zone = address.indexOf('%')
    const trimmed = zone === -1 ? address : address.slice(0, zone)

    return trimmed.toLowerCase()
  }

  /**
   * Packs a dotted IPv4 address into an unsigned 32-bit integer
   * @param address validated IPv4 string
   */
  private static ipv4ToInt(address: string): number {
    const parts = address.split('.')
    const first = Number(parts[0] ?? 0)
    const second = Number(parts[1] ?? 0)
    const third = Number(parts[2] ?? 0)
    const fourth = Number(parts[3] ?? 0)

    return ((first << 24) | (second << 16) | (third << 8) | fourth) >>> 0
  }

  /**
   * Packs an IPv6 address into a 128-bit unsigned bigint
   * @param address validated IPv6 string without zone id
   */
  private static ipv6ToBigInt(address: string): bigint {
    const [front = '', back] = address.split('::')
    const head = front === '' ? [] : front.split(':')
    const tail = back === undefined || back === '' ? [] : back.split(':')

    const expand = (items: readonly string[]): number[] => {
      const out: number[] = []
      for (const item of items) {
        if (item.includes('.')) {
          const ipv4 = ProxyProtocolHandler.ipv4ToInt(item)
          out.push((ipv4 >>> 16) & 0xffff, ipv4 & 0xffff)
        } else {
          out.push(Number.parseInt(item, 16))
        }
      }

      return out
    }

    const left = expand(head)
    const right = expand(tail)
    const gap = Math.max(8 - left.length - right.length, 0)
    const hextets = [...left, ...new Array<number>(gap).fill(0), ...right]

    let value = 0n
    for (const part of hextets) {
      value = (value << 16n) | BigInt(part & 0xffff)
    }

    return value
  }

  /**
   * Formats 16 IPv6 bytes in canonical compressed text
   * @param bytes backing byte array
   * @param offset index of the first IPv6 byte
   */
  private static formatIPv6(bytes: Uint8Array, offset: number): string {
    const hextets = new Array<number>(8)
    for (let index = 0; index < 8; index++) {
      const at = offset + index * 2
      hextets[index] = ((bytes[at] ?? 0) << 8) | (bytes[at + 1] ?? 0)
    }

    let bestStart = -1
    let bestLength = 1
    let runStart = -1
    for (let index = 0; index < 8; index++) {
      if (hextets[index] === 0) {
        if (runStart === -1) runStart = index
        const length = index - runStart + 1
        if (length > bestLength) {
          bestStart = runStart
          bestLength = length
        }
      } else {
        runStart = -1
      }
    }

    if (bestStart === -1) {
      return hextets.map((part: number): string => part.toString(16)).join(':')
    }

    const left = hextets
      .slice(0, bestStart)
      .map((part: number): string => part.toString(16))
      .join(':')
    const right = hextets
      .slice(bestStart + bestLength)
      .map((part: number): string => part.toString(16))
      .join(':')
    return `${left}::${right}`
  }

  /**
   * Formats 4 IPv4 bytes in dotted decimal notation
   * @param bytes backing byte array
   * @param offset index of the first IPv4 byte
   */
  private static formatIPv4(bytes: Uint8Array, offset: number): string {
    return `${String(bytes[offset] ?? 0)}.${String(bytes[offset + 1] ?? 0)}.${String(bytes[offset + 2] ?? 0)}.${String(bytes[offset + 3] ?? 0)}`
  }

  /**
   * Reads a NUL-terminated UTF-8 string from a fixed slice
   * @param bytes backing byte array
   * @param offset start index
   * @param length slice length
   */
  private static readCString(
    bytes: Uint8Array,
    offset: number,
    length: number,
  ): string {
    let end = offset
    const limit = offset + length
    while (end < limit && bytes[end] !== 0) end += 1

    return ProxyProtocolHandler.utf8Decoder.decode(bytes.subarray(offset, end))
  }

  /**
   * Checks a 32-bit IPv4 address against configured rules
   * @param value unsigned 32-bit address
   */
  private matchesIPv4(value: number): boolean {
    for (const rule of this.ipv4Rules) {
      if ((value & rule.mask) >>> 0 === rule.network) return true
    }

    return false
  }

  /**
   * Checks a 128-bit IPv6 address against configured rules
   * @param value unsigned 128-bit address
   */
  private matchesIPv6(value: bigint): boolean {
    for (const rule of this.ipv6Rules) {
      if ((value & rule.mask) === rule.network) return true
    }

    return false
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
    const v1 = ProxyProtocolHandler.v1Signature
    const v2 = ProxyProtocolHandler.v2Signature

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
   * Parses a PROXY v1 text header, or null if more bytes are needed
   * @param input buffered bytes starting with PROXY space
   */
  private parseV1(input: ByteBuf): ParsedHeader | null {
    const maxLine = Math.min(
      ProxyProtocolHandler.maxV1Length,
      this.maxHeaderLength,
    )
    const readable = input.readableBytes
    const bytes = input.array
    const start = input.arrayOffset + input.readerIndex
    const searchLimit = Math.min(readable, maxLine)

    let lfIndex = -1
    for (let index = 0; index < searchLimit; index++) {
      if (bytes[start + index] === 0x0a) {
        lfIndex = index
        break
      }
    }

    if (lfIndex === -1) {
      if (readable >= maxLine) {
        throw new DecoderError('Proxy header is too large')
      }

      return null
    }

    if (lfIndex === 0 || bytes[start + lfIndex - 1] !== 0x0d) {
      throw new DecoderError('Proxy header is invalid')
    }

    const lineLength = lfIndex - 1
    for (let index = 0; index < lineLength; index++) {
      const byte = bytes[start + index] ?? 0
      if (byte < 0x20 || byte >= 0x7f) {
        throw new DecoderError('Proxy header is invalid')
      }
    }

    const line = ProxyProtocolHandler.asciiDecoder.decode(
      bytes.subarray(start, start + lineLength),
    )
    const parts = line.split(' ')
    const family = parts[1]

    if (family === 'UNKNOWN') {
      return {
        address: {
          sourceAddress: '',
          sourcePort: 0,
          destinationAddress: '',
          destinationPort: 0,
          version: 1,
          local: true,
        },
        length: lfIndex + 1,
      }
    }

    if ((family !== 'TCP4' && family !== 'TCP6') || parts.length !== 6) {
      throw new DecoderError('Proxy header is invalid')
    }

    const sourceAddress = parts[2] ?? ''
    const destinationAddress = parts[3] ?? ''
    const sourcePortText = parts[4] ?? ''
    const destinationPortText = parts[5] ?? ''
    const validAddress = family === 'TCP4' ? isIPv4 : isIPv6
    if (!validAddress(sourceAddress) || !validAddress(destinationAddress)) {
      throw new DecoderError('Proxy header is invalid')
    }

    const sourcePort = ProxyProtocolHandler.parsePort(sourcePortText)
    const destinationPort = ProxyProtocolHandler.parsePort(destinationPortText)

    return {
      address: {
        sourceAddress,
        sourcePort,
        destinationAddress,
        destinationPort,
        version: 1,
        local: false,
      },
      length: lfIndex + 1,
    }
  }

  /**
   * Parses a PROXY v2 binary header, or null if more bytes are needed
   * @param input buffered bytes starting with the v2 signature
   */
  private parseV2(input: ByteBuf): ParsedHeader | null {
    const readable = input.readableBytes
    if (readable < ProxyProtocolHandler.v2FixedLength) return null

    const bytes = input.array
    const start = input.arrayOffset + input.readerIndex
    const versionCommand = bytes[start + 12] ?? 0
    const version = versionCommand >>> 4
    const command = versionCommand & 0x0f
    if (version !== 2 || (command !== 0 && command !== 1)) {
      throw new DecoderError('Proxy header is invalid')
    }

    const familyProtocol = bytes[start + 13] ?? 0
    const family = familyProtocol >>> 4
    const protocol = familyProtocol & 0x0f
    if (family > 3 || protocol > 2) {
      throw new DecoderError('Proxy header is invalid')
    }

    const bodyLength =
      ((bytes[start + 14] ?? 0) << 8) | (bytes[start + 15] ?? 0)
    const totalLength = ProxyProtocolHandler.v2FixedLength + bodyLength
    if (totalLength > this.maxHeaderLength) {
      throw new DecoderError('Proxy header is too large')
    }

    if (readable < totalLength) return null

    if (command === 0 || (family === 0 && protocol === 0)) {
      return {
        address: {
          sourceAddress: '',
          sourcePort: 0,
          destinationAddress: '',
          destinationPort: 0,
          version: 2,
          local: true,
        },
        length: totalLength,
      }
    }

    const bodyStart = start + ProxyProtocolHandler.v2FixedLength
    if (family === 1 && (protocol === 1 || protocol === 2)) {
      if (bodyLength < 12) throw new DecoderError('Proxy header is invalid')

      return {
        address: {
          sourceAddress: ProxyProtocolHandler.formatIPv4(bytes, bodyStart),
          sourcePort:
            ((bytes[bodyStart + 8] ?? 0) << 8) | (bytes[bodyStart + 9] ?? 0),
          destinationAddress: ProxyProtocolHandler.formatIPv4(
            bytes,
            bodyStart + 4,
          ),
          destinationPort:
            ((bytes[bodyStart + 10] ?? 0) << 8) | (bytes[bodyStart + 11] ?? 0),
          version: 2,
          local: false,
        },
        length: totalLength,
      }
    }

    if (family === 2 && (protocol === 1 || protocol === 2)) {
      if (bodyLength < 36) throw new DecoderError('Proxy header is invalid')

      return {
        address: {
          sourceAddress: ProxyProtocolHandler.formatIPv6(bytes, bodyStart),
          sourcePort:
            ((bytes[bodyStart + 32] ?? 0) << 8) | (bytes[bodyStart + 33] ?? 0),
          destinationAddress: ProxyProtocolHandler.formatIPv6(
            bytes,
            bodyStart + 16,
          ),
          destinationPort:
            ((bytes[bodyStart + 34] ?? 0) << 8) | (bytes[bodyStart + 35] ?? 0),
          version: 2,
          local: false,
        },
        length: totalLength,
      }
    }

    if (family === 3 && (protocol === 1 || protocol === 2)) {
      if (bodyLength < 216) throw new DecoderError('Proxy header is invalid')

      return {
        address: {
          sourceAddress: ProxyProtocolHandler.readCString(
            bytes,
            bodyStart,
            108,
          ),
          sourcePort: 0,
          destinationAddress: ProxyProtocolHandler.readCString(
            bytes,
            bodyStart + 108,
            108,
          ),
          destinationPort: 0,
          version: 2,
          local: false,
        },
        length: totalLength,
      }
    }

    throw new DecoderError('Proxy header is invalid')
  }

  /**
   * Parses a decimal TCP or UDP port
   * @param text port digits
   */
  private static parsePort(text: string): number {
    if (!ProxyProtocolHandler.portPattern.test(text)) {
      throw new DecoderError('Proxy header is invalid')
    }

    const port = Number(text)
    if (port < 0 || port > 65535) {
      throw new DecoderError('Proxy header is invalid')
    }

    return port
  }

  /**
   * Records the parsed address, removes this handler and forwards trailing bytes
   * @param context pipeline slot
   * @param parsed decoded header and byte length
   * @param remainder uncopied trailing bytes from the last chunk, or null
   */
  private complete(
    context: HandlerContext,
    parsed: ParsedHeader,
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
