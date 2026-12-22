import { describe, expect, test } from 'bun:test'

import {
  BinaryWebSocketFrame,
  ByteBuf,
  CorruptedFrameError,
  DecoderError,
  DelimiterBasedFrameDecoder,
  EmbeddedChannel,
  FixedLengthFrameDecoder,
  HttpObjectAggregator,
  HttpRequestDecoder,
  HttpResponseDecoder,
  LengthFieldBasedFrameDecoder,
  LineBasedFrameDecoder,
  WebSocketFrameDecoder,
  WebSocketFrameEncoder,
} from '../../src/index.ts'
import { BunRuntime } from '../../src/runtime/bun/index.ts'
import { NodeRuntime } from '../../src/runtime/node/index.ts'
import { Runtime } from '../../src/runtime/index.ts'
import { KeyExchange } from '../../src/reliable/cipher/index.ts'
import { ReliableHandler } from '../../src/reliable/handler/index.ts'
import { DatagramPacket } from '../../src/udp/packet/index.ts'

/**
 * Deterministic generator for repeatable fuzz cases
 * @class
 */
class Random {
  /**
   * Current xorshift32 state
   */
  private state: number

  /**
   * @param seed initial non-zero seed
   */
  public constructor(seed: number) {
    this.state = seed >>> 0 || 1
  }

  /**
   * Next unsigned 32-bit value
   */
  public next(): number {
    let value = this.state
    value ^= value << 13
    value ^= value >>> 17
    value ^= value << 5
    this.state = value >>> 0
    return this.state
  }

  /**
   * Random integer in [0, bound)
   * @param bound exclusive upper bound
   */
  public int(bound: number): number {
    return this.next() % bound
  }

  /**
   * Random byte buffer of length in [0, maxLength]
   * @param maxLength longest array to produce
   */
  public bytes(maxLength: number): Uint8Array {
    const length = this.int(maxLength + 1)
    const out = new Uint8Array(length)
    for (let index = 0; index < length; index++) {
      out[index] = this.next() & 0xff
    }

    return out
  }

  /**
   * Mutates a copy of a corpus seed with random byte edits
   * @param seed starting bytes
   */
  public mutate(seed: Uint8Array): Uint8Array {
    const interesting = [
      0x00, 0x01, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x1f, 0x20, 0x3a, 0x7f, 0x80,
      0xc0, 0xfe, 0xff,
    ]
    let out = Uint8Array.from(seed)
    const edits = 1 + this.int(6)
    for (let step = 0; step < edits; step++) {
      const mode = this.int(5)
      if (mode === 0 && out.length > 0) {
        const at = this.int(out.length)
        out[at] = (out[at] ?? 0) ^ (1 << this.int(8))
      } else if (mode === 1 && out.length > 0) {
        const at = this.int(out.length)
        out[at] = interesting[this.int(interesting.length)] ?? 0
      } else if (mode === 2 && out.length < 512) {
        const at = this.int(out.length + 1)
        const next = new Uint8Array(out.length + 1)
        next.set(out.subarray(0, at), 0)
        next[at] =
          interesting[this.int(interesting.length)] ?? this.next() & 0xff
        next.set(out.subarray(at), at + 1)
        out = next
      } else if (mode === 3 && out.length > 1) {
        const start = this.int(out.length)
        const end = Math.min(out.length, start + 1 + this.int(16))
        const next = new Uint8Array(out.length - (end - start))
        next.set(out.subarray(0, start), 0)
        next.set(out.subarray(end), start)
        out = next
      } else if (out.length > 0) {
        const at = this.int(out.length)
        out[at] = this.next() & 0xff
      }
    }

    return out
  }

  /**
   * Splits bytes into random chunks and feeds them into a channel
   * @param channel target channel
   * @param input raw bytes to feed
   */
  public feed(channel: EmbeddedChannel, input: Uint8Array): void {
    let offset = 0
    while (offset < input.length && channel.isActive) {
      const remaining = input.length - offset
      const step = 1 + this.int(Math.min(remaining, 32))
      channel.writeInbound(ByteBuf.wrap(input.subarray(offset, offset + step)))
      offset += step
    }
  }
}

/**
 * How many fuzz cases each test runs
 */
const iterations = Math.max(100, Number(Bun.env['FUZZ_ITERATIONS'] ?? '400'))

/**
 * Encodes UTF-8 text into bytes for fuzz corpora
 * @param text seed text
 */
const ascii = (text: string): Uint8Array => new TextEncoder().encode(text)

describe('Fuzzing', (): void => {
  test('HTTP request and response decoders handle random and mutated inputs cleanly', (): void => {
    const random = new Random(0x11223344)
    const requestSeeds: readonly Uint8Array[] = [
      ascii('GET / HTTP/1.1\r\nHost: a\r\n\r\n'),
      ascii(
        'POST /submit?x=1 HTTP/1.1\r\nHost: a\r\nContent-Length: 5\r\n\r\nhello',
      ),
      ascii(
        'POST /chunk HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n5;ext=1\r\nhello\r\n0\r\nX-End: 1\r\n\r\n',
      ),
      ascii(
        'GET /ws HTTP/1.1\r\nHost: a\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n\x81\x80\x01\x02\x03\x04',
      ),
    ]
    const responseSeeds: readonly Uint8Array[] = [
      ascii('HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello'),
      ascii('HTTP/1.1 204 No Content\r\n\r\n'),
      ascii(
        'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n',
      ),
    ]

    for (let run = 0; run < iterations; run++) {
      const requestBytes =
        run % 4 === 0
          ? random.bytes(256)
          : random.mutate(
              requestSeeds[random.int(requestSeeds.length)] ??
                new Uint8Array(0),
            )
      const requestChannel = EmbeddedChannel.of(
        new HttpRequestDecoder({
          maxInitialLineLength: 128,
          maxHeaderSize: 512,
          maxChunkSize: 256,
        }),
        new HttpObjectAggregator(1024),
      )

      try {
        random.feed(requestChannel, requestBytes)
        requestChannel.checkException()
      } catch (error) {
        expect<boolean>(error instanceof DecoderError).toBe(true)
      }

      const responseBytes =
        run % 4 === 0
          ? random.bytes(256)
          : random.mutate(
              responseSeeds[random.int(responseSeeds.length)] ??
                new Uint8Array(0),
            )
      const responseChannel = EmbeddedChannel.of(
        new HttpResponseDecoder({
          maxInitialLineLength: 128,
          maxHeaderSize: 512,
          maxChunkSize: 256,
        }),
        new HttpObjectAggregator(1024),
      )

      try {
        random.feed(responseChannel, responseBytes)
        responseChannel.checkException()
      } catch (error) {
        expect<boolean>(error instanceof DecoderError).toBe(true)
      }
    }
  })

  test('WebSocket codec survives random frames and round-trips arbitrary payloads', (): void => {
    const random = new Random(0x55667788)
    const frameSeeds: readonly Uint8Array[] = [
      Uint8Array.of(0x82, 0x84, 0x11, 0x22, 0x33, 0x44, 0x70, 0x43, 0x55, 0x21),
      Uint8Array.of(
        0x81,
        0x85,
        0xaa,
        0xbb,
        0xcc,
        0xdd,
        0xc2,
        0xde,
        0xa0,
        0xb1,
        0xc5,
      ),
      Uint8Array.of(0x88, 0x82, 0x01, 0x02, 0x03, 0x04, 0x02, 0xea),
      Uint8Array.of(
        0x02,
        0x82,
        0x01,
        0x02,
        0x03,
        0x04,
        0x00,
        0x00,
        0x80,
        0x81,
        0x01,
        0x02,
        0x03,
        0x04,
        0x05,
      ),
    ]

    for (let run = 0; run < iterations; run++) {
      const hostile =
        run % 3 === 0
          ? random.bytes(256)
          : random.mutate(
              frameSeeds[random.int(frameSeeds.length)] ?? new Uint8Array(0),
            )
      const inPlace = run % 2 === 1
      const channel = EmbeddedChannel.of(
        new WebSocketFrameDecoder({
          expectMaskedFrames: true,
          maxFramePayloadLength: 1024,
          inPlace,
        }),
      )

      try {
        random.feed(channel, hostile)
        channel.checkException()
      } catch (error) {
        expect<boolean>(error instanceof CorruptedFrameError).toBe(true)
      }
    }

    for (let run = 0; run < Math.min(iterations, 200); run++) {
      const payload = random.bytes(run % 10 === 0 ? 4096 : 256)
      const encoder = EmbeddedChannel.of(
        new WebSocketFrameEncoder({ maskPayload: run % 2 === 0 }),
      )
      encoder.writeOutbound(new BinaryWebSocketFrame(ByteBuf.wrap(payload)))
      const encoded = encoder.readOutbound()
      expect<boolean>(encoded !== null).toBe(true)
      if (encoded === null) continue

      const decoder = EmbeddedChannel.of(
        new WebSocketFrameDecoder({
          expectMaskedFrames: run % 2 === 0,
          maxFramePayloadLength: 8192,
          inPlace: run % 3 === 0,
        }),
      )
      random.feed(decoder, encoded)
      decoder.checkException()

      const frame = decoder.readInbound<BinaryWebSocketFrame>()
      expect<boolean>(frame instanceof BinaryWebSocketFrame).toBe(true)
      expect<Uint8Array>(
        frame?.content.toUint8Array() ?? new Uint8Array(),
      ).toEqual(payload)
    }
  })

  test('framing decoders and reliable UDP reject arbitrary corrupted inputs cleanly', (): void => {
    const random = new Random(0x99aabbcc)
    const serverKey = new KeyExchange(KeyExchange.generateKeyPair())
    const clientKey = new KeyExchange(KeyExchange.generateKeyPair())
    const salt = Uint8Array.of(1, 2, 3, 4, 5, 6, 7, 8)
    const sender = clientKey.derive(serverKey.publicKey, salt, true)
    const receiver = serverKey.derive(clientKey.publicKey, salt, false)
    const validPacket = sender.seal(new Uint8Array(20).fill(3))
    const open = receiver.open(validPacket)
    expect<boolean>(open !== null).toBe(true)

    const reliable = new ReliableHandler({
      role: 'server',
      lanes: [{ delivery: 'reliable-ordered' }],
    })
    const udpChannel = EmbeddedChannel.of(reliable)

    for (let run = 0; run < iterations; run++) {
      const bytes = random.bytes(256)
      const lengthChannel = EmbeddedChannel.of(
        new LengthFieldBasedFrameDecoder({
          maxFrameLength: 128,
          lengthFieldLength: 4,
          initialBytesToStrip: 4,
        }),
      )
      try {
        random.feed(lengthChannel, bytes)
        lengthChannel.checkException()
      } catch (error) {
        expect<boolean>(error instanceof DecoderError).toBe(true)
      }

      const lineChannel = EmbeddedChannel.of(
        new LineBasedFrameDecoder({ maxLength: 64 }),
      )
      try {
        random.feed(lineChannel, bytes)
        lineChannel.checkException()
      } catch (error) {
        expect<boolean>(error instanceof DecoderError).toBe(true)
      }

      const delimiterChannel = EmbeddedChannel.of(
        new DelimiterBasedFrameDecoder({
          maxFrameLength: 64,
          delimiters: [Uint8Array.of(0x00), Uint8Array.of(0x0d, 0x0a)],
        }),
      )
      try {
        random.feed(delimiterChannel, bytes)
        delimiterChannel.checkException()
      } catch (error) {
        expect<boolean>(error instanceof DecoderError).toBe(true)
      }

      const fixedChannel = EmbeddedChannel.of(new FixedLengthFrameDecoder(7))
      random.feed(fixedChannel, bytes)
      fixedChannel.checkException()

      const forged = run % 2 === 0 ? random.mutate(validPacket) : bytes
      const opened = receiver.open(forged)
      expect<boolean>(opened === null).toBe(true)

      udpChannel.writeInbound(
        new DatagramPacket(ByteBuf.wrap(bytes), {
          hostname: '127.0.0.1',
          port: 40000 + (run % 16),
        }),
      )
      udpChannel.checkException()
    }

    void udpChannel.close()
  })
  test.skipIf(!Runtime.isBun)(
    'reads and refuses the same XML on Node as on Bun',
    (): void => {
      const random = new Random(0x71c4)
      const bun = new BunRuntime()
      const node = new NodeRuntime()
      const documents = [
        '<?xml version="1.0"?>\n<a b="1" c=\'x\ty\'><b>x &amp; y</b> <b/></a>',
        '<a>&#65;<!-- note --><![CDATA[<b>]]>\r\n<b> </b>&#x1F600;</a>',
        '<a><b><c>1</c><c>2</c></b><?note a>b?></a>\n<!-- end -->',
      ]
      const pieces = [
        ...['<', '>', '&', ';', '/', '"', "'", '=', ' ', '\t', '\r', ']', '-'],
        ...['<a>', '</a>', '<b/>', '<!--', '-->', '<![CDATA[', ']]>'],
        ...[
          '&lt;',
          '&#10;',
          '&#128;',
          '&#0;',
          '&no;',
          '\0',
          '\u00a0',
          'é',
          ' b="2"',
        ],
      ]
      const read = (
        runtime: BunRuntime | NodeRuntime,
        text: string,
      ): unknown => {
        try {
          return runtime.parseXml(text)
        } catch {
          return 'refused'
        }
      }

      for (let run = 0; run < iterations; run++) {
        let text = documents[random.int(documents.length)] ?? ''
        for (let edits = random.int(4); edits > 0; edits--) {
          const at = random.int(text.length + 1)
          const piece = pieces[random.int(pieces.length)] ?? ''
          text = `${text.slice(0, at)}${piece}${text.slice(at + random.int(3))}`
        }

        expect<unknown>(read(node, text), text).toEqual(read(bun, text))
      }
    },
  )
})
