import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import { Channel } from '../../../src/channel/index.ts'
import {
  ProxyProtocolHandler,
  type ProxyAddress,
} from '../../../src/codec/index.ts'
import { DecoderError } from '../../../src/error/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'
import { Recorder } from '../../fixtures/recorder/index.ts'
import { FakeTransport } from '../../fixtures/transport/index.ts'

/**
 * PROXY v2 12-byte signature
 */
const v2Signature = [
  0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51, 0x55, 0x49, 0x54, 0x0a,
]

/**
 * Builds a PROXY v2 binary header with optional trailing TLVs
 * @param command 0 for LOCAL or 1 for PROXY
 * @param familyProtocol high nibble family, low nibble protocol
 * @param body address and TLV payload
 */
const v2Header = (
  command: number,
  familyProtocol: number,
  body: readonly number[],
): number[] => [
  ...v2Signature,
  0x20 | command,
  familyProtocol,
  (body.length >>> 8) & 0xff,
  body.length & 0xff,
  ...body,
]

/**
 * Builds a channel with a custom remote peer IP and a ProxyProtocolHandler
 * @param remoteAddress simulated peer IP
 * @param handler proxy protocol handler
 */
const withRemote = (
  remoteAddress: string,
  handler: ProxyProtocolHandler,
): {
  readonly channel: Channel
  readonly transport: FakeTransport
  readonly recorder: Recorder
} => {
  const transport = new FakeTransport()
  Object.defineProperty(transport, 'remoteAddress', {
    /**
     * Simulated remote IP
     */
    value: remoteAddress,
  })
  const recorder = new Recorder('end')
  const channel = new Channel(transport, {
    /**
     * Quiet test logger
     */
    logger: new MemoryLogger(),
  })
  channel.pipeline.addLast<ProxyProtocolHandler>('proxy', handler)
  channel.pipeline.addLast<Recorder>('end', recorder)
  channel.activate()
  return { channel, transport, recorder }
}

describe('ProxyProtocolHandler', (): void => {
  test('parses PROXY v1 headers, forwards trailing bytes and removes itself', async (): Promise<void> => {
    const ipv4 = new Harness(
      new ProxyProtocolHandler({
        /**
         * Trust local loopback
         */
        trustedProxies: ['127.0.0.1'],
      }),
    )
    const v1Line = 'PROXY TCP4 203.0.113.5 198.51.100.2 54321 443\r\n'
    const payload = 'GET / HTTP/1.1\r\n\r\n'
    const bytes = new TextEncoder().encode(`${v1Line}${payload}`)

    await ipv4.feed(
      bytes.subarray(0, 4),
      bytes.subarray(4, 20),
      bytes.subarray(20),
    )

    expect<ProxyAddress | null>(
      ipv4.channel.attributes.get<ProxyAddress>(ProxyProtocolHandler.address),
    ).toEqual({
      sourceAddress: '203.0.113.5',
      sourcePort: 54321,
      destinationAddress: '198.51.100.2',
      destinationPort: 443,
      version: 1,
      local: false,
    })
    expect<string[]>(ipv4.texts()).toEqual([payload])
    expect<string[]>(ipv4.channel.pipeline.names()).toEqual(['end'])

    await ipv4.feed('PROXY TCP4 1.1.1.1 2.2.2.2 1 2\r\n')
    expect<string[]>(ipv4.texts()).toEqual([
      payload,
      'PROXY TCP4 1.1.1.1 2.2.2.2 1 2\r\n',
    ])

    const ipv6 = new Harness(
      new ProxyProtocolHandler({
        /**
         * Trust local loopback
         */
        trustedProxies: ['127.0.0.0/8'],
      }),
    )
    await ipv6.feed('PROXY TCP6 2001:db8::1 2001:db8::2 1234 80\r\nhello')
    expect<ProxyAddress | null>(
      ipv6.channel.attributes.get<ProxyAddress>(ProxyProtocolHandler.address),
    ).toEqual({
      sourceAddress: '2001:db8::1',
      sourcePort: 1234,
      destinationAddress: '2001:db8::2',
      destinationPort: 80,
      version: 1,
      local: false,
    })
    expect<string[]>(ipv6.texts()).toEqual(['hello'])

    const unknown = new Harness(
      new ProxyProtocolHandler({
        /**
         * Trust local loopback
         */
        trustedProxies: ['127.0.0.1'],
      }),
    )
    await unknown.feed('PROXY UNKNOWN ignored stuff\r\nping')
    expect<ProxyAddress | null>(
      unknown.channel.attributes.get<ProxyAddress>(
        ProxyProtocolHandler.address,
      ),
    ).toEqual({
      sourceAddress: '',
      sourcePort: 0,
      destinationAddress: '',
      destinationPort: 0,
      version: 1,
      local: true,
    })
    expect<string[]>(unknown.texts()).toEqual(['ping'])
  })

  test('parses PROXY v2 IPv4, IPv6, LOCAL and skips TLV extensions', async (): Promise<void> => {
    const ipv4Body = [
      192, 0, 2, 10, 198, 51, 100, 20, 0x1f, 0x90, 0x01, 0xbb, 0x01, 0x00, 0x02,
      0xaa, 0xbb,
    ]
    const ipv4 = new Harness(
      new ProxyProtocolHandler({
        /**
         * Trust local loopback
         */
        trustedProxies: ['127.0.0.1'],
      }),
    )
    const rawIpv4 = Uint8Array.from([
      ...v2Header(1, 0x11, ipv4Body),
      0x68,
      0x69,
    ])
    await ipv4.feed(rawIpv4.subarray(0, 10), rawIpv4.subarray(10))

    expect<ProxyAddress | null>(
      ipv4.channel.attributes.get<ProxyAddress>(ProxyProtocolHandler.address),
    ).toEqual({
      sourceAddress: '192.0.2.10',
      sourcePort: 8080,
      destinationAddress: '198.51.100.20',
      destinationPort: 443,
      version: 2,
      local: false,
    })
    expect<string[]>(ipv4.texts()).toEqual(['hi'])
    expect<string[]>(ipv4.channel.pipeline.names()).toEqual(['end'])

    const ipv6Body = [
      0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0x20, 0x01,
      0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0x10, 0x00, 0x00, 0x50,
    ]
    const ipv6 = new Harness(
      new ProxyProtocolHandler({
        /**
         * Trust local loopback
         */
        trustedProxies: ['127.0.0.1'],
      }),
    )
    await ipv6.feed(
      Uint8Array.from([...v2Header(1, 0x21, ipv6Body), 0x6f, 0x6b]),
    )

    expect<ProxyAddress | null>(
      ipv6.channel.attributes.get<ProxyAddress>(ProxyProtocolHandler.address),
    ).toEqual({
      sourceAddress: '2001:db8::1',
      sourcePort: 4096,
      destinationAddress: '2001:db8::2',
      destinationPort: 80,
      version: 2,
      local: false,
    })
    expect<string[]>(ipv6.texts()).toEqual(['ok'])

    const local = new Harness(
      new ProxyProtocolHandler({
        /**
         * Trust local loopback
         */
        trustedProxies: ['127.0.0.1'],
      }),
    )
    await local.feed(Uint8Array.from([...v2Header(0, 0x00, []), 0x79]))
    expect<ProxyAddress | null>(
      local.channel.attributes.get<ProxyAddress>(ProxyProtocolHandler.address),
    ).toEqual({
      sourceAddress: '',
      sourcePort: 0,
      destinationAddress: '',
      destinationPort: 0,
      version: 2,
      local: true,
    })
    expect<string[]>(local.texts()).toEqual(['y'])
  })

  test('enforces CIDR trust, optional passthrough and header caps', (): void => {
    const trusted = new ProxyProtocolHandler({
      /**
       * IPv4 and IPv6 trusted ranges
       */
      trustedProxies: ['10.0.0.0/8', 'fc00::/7', '::1'],
    })
    expect<boolean>(trusted.isTrusted('10.20.30.40')).toBe(true)
    expect<boolean>(trusted.isTrusted('::ffff:10.1.2.3')).toBe(true)
    expect<boolean>(trusted.isTrusted('fd12:3456::1')).toBe(true)
    expect<boolean>(trusted.isTrusted('::1')).toBe(true)
    expect<boolean>(trusted.isTrusted('192.168.1.1')).toBe(false)
    expect<boolean>(trusted.isTrusted('2001:db8::1')).toBe(false)

    const untrusted = withRemote(
      '198.51.100.9',
      new ProxyProtocolHandler({
        /**
         * Only internal proxies trusted
         */
        trustedProxies: ['10.0.0.0/8'],
      }),
    )
    expect<boolean>(untrusted.transport.ended).toBe(true)
    expect<boolean>(untrusted.recorder.errors[0] instanceof DecoderError).toBe(
      true,
    )
    expect<string>(
      (untrusted.recorder.errors[0] as Error | undefined)?.message ?? '',
    ).toBe('Proxy is not trusted')

    const optionalPlain = withRemote(
      '198.51.100.9',
      new ProxyProtocolHandler({
        /**
         * Only internal proxies trusted
         */
        trustedProxies: ['10.0.0.0/8'],
        /**
         * Allow direct non-PROXY traffic
         */
        optional: true,
      }),
    )
    optionalPlain.channel.receiveBytes(
      new TextEncoder().encode('GET / HTTP/1.1'),
    )
    expect<boolean>(optionalPlain.transport.ended).toBe(false)
    expect<string[]>(optionalPlain.channel.pipeline.names()).toEqual(['end'])
    expect<string>(
      (optionalPlain.recorder.messages[0] as ByteBuf | undefined)?.toString() ??
        '',
    ).toBe('GET / HTTP/1.1')

    const optionalSpoof = withRemote(
      '198.51.100.9',
      new ProxyProtocolHandler({
        /**
         * Only internal proxies trusted
         */
        trustedProxies: ['10.0.0.0/8'],
        /**
         * Allow direct non-PROXY traffic
         */
        optional: true,
      }),
    )
    optionalSpoof.channel.receiveBytes(
      new TextEncoder().encode('PROXY TCP4 1.2.3.4 5.6.7.8 111 222\r\n'),
    )
    expect<boolean>(optionalSpoof.transport.ended).toBe(true)
    expect<string>(
      (optionalSpoof.recorder.errors[0] as Error | undefined)?.message ?? '',
    ).toBe('Proxy is not trusted')

    const capped = withRemote(
      '127.0.0.1',
      new ProxyProtocolHandler({
        /**
         * Trust local loopback
         */
        trustedProxies: ['127.0.0.1'],
        /**
         * Tiny cap to reject oversized v2 TLVs
         */
        maxHeaderLength: 24,
      }),
    )
    capped.channel.receiveBytes(
      Uint8Array.from(v2Header(0, 0x00, new Array<number>(16).fill(0))),
    )
    expect<boolean>(capped.transport.ended).toBe(true)
    expect<string>(
      (capped.recorder.errors[0] as Error | undefined)?.message ?? '',
    ).toBe('Proxy header is too large')
  })

  test('enforces headerTimeout against stalled prefixes and matches IPv4-mapped IPv6 rules symmetrically', async (): Promise<void> => {
    const symmetric = new ProxyProtocolHandler({
      /**
       * IPv4-mapped IPv6 CIDR and host rules
       */
      trustedProxies: ['::ffff:10.0.0.0/104', '::ffff:127.0.0.1'],
    })
    expect<boolean>(symmetric.isTrusted('10.1.2.3')).toBe(true)
    expect<boolean>(symmetric.isTrusted('::ffff:10.1.2.3')).toBe(true)
    expect<boolean>(symmetric.isTrusted('127.0.0.1')).toBe(true)
    expect<boolean>(symmetric.isTrusted('::ffff:127.0.0.1')).toBe(true)
    expect<boolean>(symmetric.isTrusted('192.168.1.1')).toBe(false)

    const allIpv6 = new ProxyProtocolHandler({
      /**
       * Broad IPv6 range must not match plain IPv4 peers
       */
      trustedProxies: ['::/0'],
    })
    expect<boolean>(allIpv6.isTrusted('2001:db8::1')).toBe(true)
    expect<boolean>(allIpv6.isTrusted('198.51.100.1')).toBe(false)

    const slowloris = withRemote(
      '127.0.0.1',
      new ProxyProtocolHandler({
        /**
         * Trust local loopback
         */
        trustedProxies: ['127.0.0.1'],
        /**
         * Tight header timeout for slow prefix test
         */
        headerTimeout: 40,
      }),
    )
    slowloris.channel.receiveBytes(Uint8Array.of(0x50))
    await Bun.sleep(80)

    expect<boolean>(slowloris.transport.ended).toBe(true)
    expect<string>(
      (slowloris.recorder.errors[0] as Error | undefined)?.message ?? '',
    ).toBe('Proxy header timed out')
  })

  test('grows fixed-capacity slices and caps buffered bytes past maxHeaderLength', (): void => {
    const growing = withRemote(
      '127.0.0.1',
      new ProxyProtocolHandler({
        /**
         * Trust local loopback
         */
        trustedProxies: ['127.0.0.1'],
        /**
         * Small header cap below the combined trailing payload
         */
        maxHeaderLength: 64,
      }),
    )
    const first = ByteBuf.wrap(new TextEncoder().encode('PROXY ')).slice(0, 6)
    const payload = 'x'.repeat(200)
    const second = ByteBuf.fromString(
      `TCP4 1.2.3.4 5.6.7.8 111 222\r\n${payload}`,
    )

    growing.channel.receive(first, first.readableBytes)
    growing.channel.receive(second, second.readableBytes)

    expect<ProxyAddress | null>(
      growing.channel.attributes.get<ProxyAddress>(
        ProxyProtocolHandler.address,
      ),
    ).toEqual({
      sourceAddress: '1.2.3.4',
      sourcePort: 111,
      destinationAddress: '5.6.7.8',
      destinationPort: 222,
      version: 1,
      local: false,
    })
    const combined = growing.recorder.messages
      .map((item: unknown): string =>
        item instanceof ByteBuf ? item.toString() : '',
      )
      .join('')
    expect<string>(combined).toBe(payload)

    const oversized = withRemote(
      '127.0.0.1',
      new ProxyProtocolHandler({
        /**
         * Trust local loopback
         */
        trustedProxies: ['127.0.0.1'],
        /**
         * Small header cap
         */
        maxHeaderLength: 32,
      }),
    )
    oversized.channel.receive(ByteBuf.fromString('PROXY '), 6)
    oversized.channel.receive(ByteBuf.fromString('A'.repeat(4096)), 4096)

    expect<boolean>(oversized.transport.ended).toBe(true)
    expect<string>(
      (oversized.recorder.errors[0] as Error | undefined)?.message ?? '',
    ).toBe('Proxy header is too large')
  })
})
