import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../../src/buffer/index.ts'
import {
  OutboundHandlerAdapter,
  type HandlerContext,
} from '../../../../src/channel/index.ts'
import { DecoderError } from '../../../../src/codec/error/index.ts'
import {
  FullHttpRequest,
  FullHttpResponse,
  HttpCompressionHandler,
  HttpHeaders,
  HttpMethod,
  HttpObjectAggregator,
  type HttpRequest,
  HttpResponseDecoder,
  HttpResponseStatus,
  HttpServerCodec,
  HttpVersion,
} from '../../../../src/codec/http/index.ts'
import {
  WebSocketFrameDecoder,
  WebSocketFrameEncoder,
  WebSocketUpgrade,
} from '../../../../src/codec/websocket/index.ts'
import { EmbeddedChannel } from '../../../../src/channel/embedded/index.ts'

/**
 * Repeatable compressible payload well above the default threshold
 */
const payload = 'netify-http-compression-payload '.repeat(40)

/**
 * Builds an inbound GET or HEAD request with optional Accept-Encoding
 * @param acceptEncoding raw Accept-Encoding value, or null
 * @param method HTTP method, GET by default
 */
const requestWith = (
  acceptEncoding: string | null,
  method: HttpMethod = HttpMethod.GET,
): FullHttpRequest => {
  const headers = new HttpHeaders()
  if (acceptEncoding !== null) headers.set('Accept-Encoding', acceptEncoding)

  return new FullHttpRequest(method, '/data', undefined, undefined, headers)
}

/**
 * Builds an outbound full response with Content-Length set
 * @param body response text or bytes
 * @param headers starting headers
 * @param status response status, 200 OK by default
 */
const responseOf = (
  body: string | Uint8Array,
  headers: HttpHeaders = new HttpHeaders(),
  status: HttpResponseStatus = HttpResponseStatus.OK,
): FullHttpResponse => {
  const bytes = typeof body === 'string' ? new TextEncoder().encode(body) : body
  headers.set('Content-Length', bytes.length)
  return new FullHttpResponse(
    status,
    ByteBuf.wrap(bytes),
    HttpVersion.HTTP_1_1,
    headers,
  )
}

/**
 * Captures outbound HTTP responses before the channel head
 * @class
 */
class ResponseRecorder extends OutboundHandlerAdapter {
  /**
   * Outbound responses seen so far
   */
  public readonly responses: FullHttpResponse[]

  /**
   * Starts empty
   */
  public constructor() {
    super()

    this.responses = []
  }

  /**
   * Stores full responses instead of forwarding them to raw byte transport
   * @param _context unused pipeline slot
   * @param message outbound HTTP message
   */
  public override write(_context: HandlerContext, message: unknown): void {
    if (message instanceof FullHttpResponse) this.responses.push(message)
  }
}

/**
 * Runs one request and response through a compression handler
 * @param handler compression handler under test
 * @param request inbound request
 * @param response outbound response
 */
const roundTrip = (
  handler: HttpCompressionHandler,
  request: FullHttpRequest,
  response: FullHttpResponse,
): FullHttpResponse => {
  const recorder = new ResponseRecorder()
  const channel = EmbeddedChannel.of(recorder, handler)
  channel.writeInbound(request)
  channel.writeOutbound(response)
  const out = recorder.responses[0]
  if (out === undefined) throw new Error('Expected outbound response')

  return out
}

describe('HttpCompressionHandler', (): void => {
  test('negotiates zstd and gzip with q weights, exclusions and wildcards', (): void => {
    const zstdPreferred = roundTrip(
      new HttpCompressionHandler(),
      requestWith('gzip, zstd'),
      responseOf(payload),
    )
    expect<string | null>(zstdPreferred.headers.get('content-encoding')).toBe(
      'zstd',
    )
    expect<string | null>(zstdPreferred.headers.get('vary')).toBe(
      'Accept-Encoding',
    )
    expect<number | null>(zstdPreferred.contentLength()).toBe(
      zstdPreferred.content.readableBytes,
    )
    expect<string>(
      new TextDecoder().decode(
        Bun.zstdDecompressSync(zstdPreferred.content.toUint8Array()),
      ),
    ).toBe(payload)

    const gzipWeighted = roundTrip(
      new HttpCompressionHandler({
        /**
         * Custom level valid for both zstd and gzip
         */
        level: 3,
      }),
      requestWith('zstd;q=0.4, gzip;q=0.9'),
      responseOf(payload),
    )
    expect<string | null>(gzipWeighted.headers.get('content-encoding')).toBe(
      'gzip',
    )
    expect<string>(
      new TextDecoder().decode(
        Bun.gunzipSync(Uint8Array.from(gzipWeighted.content.toUint8Array())),
      ),
    ).toBe(payload)

    const excludedZstd = roundTrip(
      new HttpCompressionHandler(),
      requestWith('zstd;q=0, *'),
      responseOf(payload),
    )
    expect<string | null>(excludedZstd.headers.get('content-encoding')).toBe(
      'gzip',
    )

    const excludedAll = roundTrip(
      new HttpCompressionHandler(),
      requestWith('zstd;q=0, gzip;q=0'),
      responseOf(payload),
    )
    expect<string | null>(excludedAll.headers.get('content-encoding')).toBe(
      null,
    )

    const wildcardOnly = roundTrip(
      new HttpCompressionHandler({
        /**
         * Prefer gzip over zstd
         */
        algorithms: ['gzip', 'zstd'],
      }),
      requestWith('*'),
      responseOf(payload),
    )
    expect<string | null>(wildcardOnly.headers.get('content-encoding')).toBe(
      'gzip',
    )

    expect<() => HttpCompressionHandler>(
      (): HttpCompressionHandler =>
        new HttpCompressionHandler({ algorithms: [] }),
    ).toThrow('Compression algorithms are invalid')
    expect<() => HttpCompressionHandler>(
      (): HttpCompressionHandler =>
        new HttpCompressionHandler({ minBytes: -1 }),
    ).toThrow('Minimum bytes is invalid')
    expect<() => HttpCompressionHandler>(
      (): HttpCompressionHandler =>
        new HttpCompressionHandler({ algorithms: ['gzip'], level: 12 }),
    ).toThrow('Compression level is invalid')
  })

  test('skips small, HEAD, status, already-encoded, no-transform and binary responses', (): void => {
    const noAccept = roundTrip(
      new HttpCompressionHandler(),
      requestWith(null),
      responseOf(payload),
    )
    expect<string | null>(noAccept.headers.get('content-encoding')).toBe(null)
    expect<string | null>(noAccept.headers.get('vary')).toBe('Accept-Encoding')

    const head = roundTrip(
      new HttpCompressionHandler(),
      requestWith('zstd', HttpMethod.HEAD),
      responseOf(payload),
    )
    expect<string | null>(head.headers.get('content-encoding')).toBe(null)

    const tooSmall = roundTrip(
      new HttpCompressionHandler({ minBytes: 512 }),
      requestWith('zstd'),
      responseOf('short body'),
    )
    expect<string | null>(tooSmall.headers.get('content-encoding')).toBe(null)

    const noContent = roundTrip(
      new HttpCompressionHandler({ minBytes: 0 }),
      requestWith('zstd'),
      responseOf(payload, new HttpHeaders(), HttpResponseStatus.NO_CONTENT),
    )
    expect<string | null>(noContent.headers.get('content-encoding')).toBe(null)

    const notModified = roundTrip(
      new HttpCompressionHandler({ minBytes: 0 }),
      requestWith('zstd'),
      responseOf(payload, new HttpHeaders(), HttpResponseStatus.NOT_MODIFIED),
    )
    expect<string | null>(notModified.headers.get('content-encoding')).toBe(
      null,
    )

    const encodedHeaders = new HttpHeaders()
    encodedHeaders.set('Content-Encoding', 'br')
    const alreadyEncoded = roundTrip(
      new HttpCompressionHandler(),
      requestWith('zstd'),
      responseOf(payload, encodedHeaders),
    )
    expect<string | null>(alreadyEncoded.headers.get('content-encoding')).toBe(
      'br',
    )

    const noTransformHeaders = new HttpHeaders()
    noTransformHeaders.set('Cache-Control', 'public, no-transform, max-age=60')
    const noTransform = roundTrip(
      new HttpCompressionHandler(),
      requestWith('zstd'),
      responseOf(payload, noTransformHeaders),
    )
    expect<string | null>(noTransform.headers.get('content-encoding')).toBe(
      null,
    )

    const skippedTypes = [
      'image/png',
      'video/mp4',
      'audio/mpeg',
      'font/woff2',
      'application/zip',
      'application/gzip',
      'application/zstd',
      'application/br',
      'application/octet-stream',
    ]
    for (const contentType of skippedTypes) {
      const headers = new HttpHeaders()
      headers.set('Content-Type', contentType)
      const out = roundTrip(
        new HttpCompressionHandler(),
        requestWith('zstd'),
        responseOf(payload, headers),
      )
      expect<string | null>(out.headers.get('content-encoding')).toBe(null)
    }

    const svgHeaders = new HttpHeaders()
    svgHeaders.set('Content-Type', 'image/svg+xml; charset=utf-8')
    const svg = roundTrip(
      new HttpCompressionHandler(),
      requestWith('zstd'),
      responseOf(payload, svgHeaders),
    )
    expect<string | null>(svg.headers.get('content-encoding')).toBe('zstd')
  })

  test('preserves Vary headers, skips incompressible data and handles pipelining', (): void => {
    const withOrigin = new HttpHeaders()
    withOrigin.set('Vary', 'Origin')
    const appended = roundTrip(
      new HttpCompressionHandler(),
      requestWith('gzip'),
      responseOf(payload, withOrigin),
    )
    expect<string | null>(appended.headers.get('vary')).toBe(
      'Origin, Accept-Encoding',
    )

    const alreadyVary = new HttpHeaders()
    alreadyVary.set('Vary', 'Origin, Accept-Encoding')
    const deduplicated = roundTrip(
      new HttpCompressionHandler(),
      requestWith('gzip'),
      responseOf(payload, alreadyVary),
    )
    expect<string | null>(deduplicated.headers.get('vary')).toBe(
      'Origin, Accept-Encoding',
    )

    const randomBytes = new Uint8Array(600)
    crypto.getRandomValues(randomBytes)
    const incompressible = roundTrip(
      new HttpCompressionHandler({ minBytes: 64 }),
      requestWith('gzip'),
      responseOf(randomBytes),
    )
    expect<string | null>(incompressible.headers.get('content-encoding')).toBe(
      null,
    )
    expect<Uint8Array>(incompressible.content.toUint8Array()).toEqual(
      randomBytes,
    )

    const pipeline = EmbeddedChannel.of(
      new HttpServerCodec(),
      new HttpObjectAggregator(1024 * 1024),
      new HttpCompressionHandler(),
    )
    const wireRequests = [
      'GET /1 HTTP/1.1\r\nHost: x\r\nAccept-Encoding: zstd\r\n\r\n',
      'GET /2 HTTP/1.1\r\nHost: x\r\n\r\n',
      'GET /3 HTTP/1.1\r\nHost: x\r\nAccept-Encoding: gzip\r\n\r\n',
    ].join('')
    pipeline.writeInbound(ByteBuf.fromString(wireRequests))

    pipeline.writeOutbound(new FullHttpResponse(HttpResponseStatus.CONTINUE))
    pipeline.writeOutbound(responseOf(payload))
    pipeline.writeOutbound(responseOf(payload))
    pipeline.writeOutbound(responseOf(payload))

    const chunks: Uint8Array[] = []
    for (;;) {
      const next = pipeline.readOutbound()
      if (next === null) break
      chunks.push(next)
    }

    const decoder = EmbeddedChannel.of(
      new HttpResponseDecoder(),
      new HttpObjectAggregator(1024 * 1024),
    )
    for (const chunk of chunks) {
      decoder.writeInbound(ByteBuf.wrap(chunk))
    }

    const r0 = decoder.readInbound<FullHttpResponse>()
    const r1 = decoder.readInbound<FullHttpResponse>()
    const r2 = decoder.readInbound<FullHttpResponse>()
    const r3 = decoder.readInbound<FullHttpResponse>()

    expect<number | undefined>(r0?.status.code).toBe(100)
    expect<string | null | undefined>(r1?.headers.get('content-encoding')).toBe(
      'zstd',
    )
    expect<string | null | undefined>(r2?.headers.get('content-encoding')).toBe(
      null,
    )
    expect<string | null | undefined>(r3?.headers.get('content-encoding')).toBe(
      'gzip',
    )
    expect<string>(
      new TextDecoder().decode(
        Bun.zstdDecompressSync(r1?.content.toUint8Array() ?? new Uint8Array()),
      ),
    ).toBe(payload)
    expect<string>(r2?.content.toString() ?? '').toBe(payload)
    expect<string>(
      new TextDecoder().decode(
        Bun.gunzipSync(
          Uint8Array.from(r3?.content.toUint8Array() ?? new Uint8Array()),
        ),
      ),
    ).toBe(payload)
  })

  test('supports filter opt-out, skips 206, weakens ETags, rejects duplicate q, bounds pending and strips on WS upgrade', (): void => {
    const filtered = roundTrip(
      new HttpCompressionHandler({
        /**
         * Opts out of compressing secret routes
         * @param request inbound request
         */
        filter: (request: HttpRequest): boolean =>
          !request.uri.startsWith('/secret'),
      }),
      new FullHttpRequest(
        HttpMethod.GET,
        '/secret',
        undefined,
        undefined,
        new HttpHeaders([['Accept-Encoding', 'zstd']]),
      ),
      responseOf(payload),
    )
    expect<string | null>(filtered.headers.get('content-encoding')).toBe(null)
    expect<string | null>(filtered.headers.get('vary')).toBe(null)

    const partialHeaders = new HttpHeaders([
      ['Content-Range', 'bytes 0-1279/2560'],
    ])
    const partial = roundTrip(
      new HttpCompressionHandler(),
      requestWith('zstd'),
      responseOf(
        payload,
        partialHeaders,
        new HttpResponseStatus(206, 'Partial Content'),
      ),
    )
    expect<string | null>(partial.headers.get('content-encoding')).toBe(null)

    const strongEtag = roundTrip(
      new HttpCompressionHandler(),
      requestWith('zstd'),
      responseOf(payload, new HttpHeaders([['ETag', '"abc123"']])),
    )
    expect<string | null>(strongEtag.headers.get('content-encoding')).toBe(
      'zstd',
    )
    expect<string | null>(strongEtag.headers.get('etag')).toBe('W/"abc123"')

    const weakEtag = roundTrip(
      new HttpCompressionHandler(),
      requestWith('zstd'),
      responseOf(payload, new HttpHeaders([['ETag', 'W/"abc123"']])),
    )
    expect<string | null>(weakEtag.headers.get('etag')).toBe('W/"abc123"')

    const duplicateQ = roundTrip(
      new HttpCompressionHandler(),
      requestWith('zstd;q=0;q=1'),
      responseOf(payload),
    )
    expect<string | null>(duplicateQ.headers.get('content-encoding')).toBe(null)
    expect<string | null>(duplicateQ.headers.get('vary')).toBe(
      'Accept-Encoding',
    )

    const bounded = EmbeddedChannel.of(
      new HttpCompressionHandler({
        /**
         * Small pending cap
         */
        maxPending: 2,
      }),
    )
    bounded.writeInbound(requestWith('zstd'))
    bounded.writeInbound(requestWith('zstd'))
    expect<() => boolean>((): boolean =>
      bounded.writeInbound(requestWith('zstd')),
    ).toThrow(DecoderError)

    const upgraded = EmbeddedChannel.of(
      new HttpServerCodec(),
      new HttpObjectAggregator(1024 * 1024),
      new HttpCompressionHandler(),
    )
    const upgrade = new WebSocketUpgrade(upgraded.pipeline)
    upgrade.install(
      new WebSocketFrameDecoder({
        /**
         * Server expects masked frames
         */
        expectMaskedFrames: true,
      }),
      new WebSocketFrameEncoder({
        /**
         * Server sends unmasked frames
         */
        maskPayload: false,
      }),
    )
    upgrade.release()
    expect<boolean>(
      upgraded.pipeline
        .names()
        .some(
          (name: string): boolean =>
            upgraded.pipeline.get(name) instanceof HttpCompressionHandler,
        ),
    ).toBe(false)
  })
})
