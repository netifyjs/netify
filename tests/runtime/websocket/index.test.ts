import { afterEach, describe, expect, test } from 'bun:test'
import { randomBytes } from 'node:crypto'
import * as net from 'node:net'

import { NodeWebSocketServer } from '../../../src/runtime/node/websocket/index.ts'
import type {
  RuntimeHeadersInit,
  RuntimeWebSocket,
  RuntimeWebSocketHandler,
  RuntimeWebSocketServer,
} from '../../../src/runtime/types/index.ts'

const servers: RuntimeWebSocketServer<unknown>[] = []
const rawClients: net.Socket[] = []

afterEach((): void => {
  while (rawClients.length > 0) {
    rawClients.pop()?.destroy()
  }

  while (servers.length > 0) {
    servers.pop()?.stop(true)
  }
})

/**
 * Generates a valid RFC 6455 Sec-WebSocket-Key value
 */
function validKey(): string {
  return randomBytes(16).toString('base64')
}

/**
 * Builds a valid masked client WebSocket frame
 * @param opcode RFC 6455 opcode
 * @param payload raw payload bytes
 */
function maskedFrame(opcode: number, payload: Uint8Array): Uint8Array {
  const mask = randomBytes(4)
  const length = payload.byteLength
  const extended = length < 126 ? 0 : 2
  const headerLength = 2 + extended + 4
  const frame = new Uint8Array(headerLength + length)

  frame[0] = 0x80 | opcode
  if (extended === 0) {
    frame[1] = 0x80 | length
  } else {
    frame[1] = 0x80 | 126
    frame[2] = length >>> 8
    frame[3] = length & 0xff
  }

  const maskStart = 2 + extended
  for (let index = 0; index < 4; index++) {
    frame[maskStart + index] = mask[index] ?? 0
  }

  for (let index = 0; index < length; index++) {
    frame[headerLength + index] = (payload[index] ?? 0) ^ (mask[index & 3] ?? 0)
  }

  return frame
}

/**
 * Sends raw HTTP bytes to a TCP server and reads the full response
 * @param port target TCP port
 * @param request raw HTTP request text
 */
function sendRawHttp(port: number, request: string): Promise<string> {
  return new Promise<string>(
    (resolve: (text: string) => void, reject: (error: Error) => void): void => {
      const socket = net.createConnection({
        /**
         * Localhost interface
         */
        host: '127.0.0.1',
        /**
         * Server port
         */
        port,
      })
      rawClients.push(socket)

      const chunks: Buffer[] = []
      socket.on('connect', (): void => {
        socket.write(request)
      })
      socket.on('data', (chunk: Buffer): void => {
        chunks.push(chunk)
      })
      socket.once('end', (): void => {
        resolve(Buffer.concat(chunks).toString('utf8'))
      })
      socket.once('close', (): void => {
        resolve(Buffer.concat(chunks).toString('utf8'))
      })
      socket.once('error', (error: Error): void => {
        reject(error)
      })
    },
  )
}

/**
 * Opens a raw TCP WebSocket connection and completes the 101 handshake
 * @param port target TCP port
 * @param path request target path
 */
function openRawWebSocket(
  port: number,
  path = '/ws',
): Promise<{
  readonly socket: net.Socket
  readonly headersText: string
  readonly trailing: Uint8Array
}> {
  return new Promise<{
    readonly socket: net.Socket
    readonly headersText: string
    readonly trailing: Uint8Array
  }>((resolve, reject): void => {
    const socket = net.createConnection({
      /**
       * Localhost interface
       */
      host: '127.0.0.1',
      /**
       * Server port
       */
      port,
    })
    rawClients.push(socket)

    const chunks: Buffer[] = []
    const onData = (chunk: Buffer): void => {
      chunks.push(chunk)
      const combined = Buffer.concat(chunks)
      const split = combined.indexOf('\r\n\r\n')
      if (split === -1) return

      socket.removeListener('data', onData)
      const headersText = combined.subarray(0, split).toString('utf8')
      const trailing = new Uint8Array(combined.subarray(split + 4))
      resolve({ socket, headersText, trailing })
    }

    socket.on('data', onData)
    socket.once('error', (error: Error): void => {
      reject(error)
    })
    socket.once('connect', (): void => {
      socket.write(
        [
          `GET ${path} HTTP/1.1`,
          `Host: 127.0.0.1:${String(port)}`,
          'Upgrade: websocket',
          'Connection: Upgrade',
          `Sec-WebSocket-Key: ${validKey()}`,
          'Sec-WebSocket-Version: 13',
          '',
          '',
        ].join('\r\n'),
      )
    })
  })
}

/**
 * Reads bytes from a raw socket up to a byte threshold
 * @param socket connected TCP socket
 * @param initial already buffered trailing bytes
 * @param minBytes minimum bytes to collect
 */
function readSocketBytes(
  socket: net.Socket,
  initial: Uint8Array,
  minBytes: number,
): Promise<Uint8Array> {
  if (initial.byteLength >= minBytes) return Promise.resolve(initial)

  return new Promise<Uint8Array>((resolve): void => {
    const parts: Buffer[] = initial.byteLength > 0 ? [Buffer.from(initial)] : []
    let total = initial.byteLength

    const finish = (): void => {
      socket.removeListener('data', onData)
      socket.removeListener('close', finish)
      socket.removeListener('end', finish)
      resolve(new Uint8Array(Buffer.concat(parts)))
    }

    const onData = (chunk: Buffer): void => {
      parts.push(chunk)
      total += chunk.byteLength
      if (total >= minBytes) finish()
    }

    socket.on('data', onData)
    socket.once('end', finish)
    socket.once('close', finish)
  })
}

/**
 * Parses unmasked server WebSocket frames from a byte buffer
 * @param bytes raw wire bytes
 */
function decodeServerFrames(
  bytes: Uint8Array,
): { readonly opcode: number; readonly payload: Uint8Array }[] {
  const frames: { readonly opcode: number; readonly payload: Uint8Array }[] = []
  let offset = 0

  while (offset + 2 <= bytes.byteLength) {
    const first = bytes[offset] ?? 0
    const second = bytes[offset + 1] ?? 0
    const opcode = first & 0x0f
    let length = second & 0x7f
    let cursor = offset + 2

    if (length === 126) {
      if (cursor + 2 > bytes.byteLength) break
      length = ((bytes[cursor] ?? 0) << 8) | (bytes[cursor + 1] ?? 0)
      cursor += 2
    } else if (length === 127) {
      if (cursor + 8 > bytes.byteLength) break
      length =
        (((bytes[cursor + 4] ?? 0) << 24) |
          ((bytes[cursor + 5] ?? 0) << 16) |
          ((bytes[cursor + 6] ?? 0) << 8) |
          (bytes[cursor + 7] ?? 0)) >>>
        0
      cursor += 8
    }

    if (cursor + length > bytes.byteLength) break
    frames.push({
      opcode,
      payload: bytes.slice(cursor, cursor + length),
    })
    offset = cursor + length
  }

  return frames
}

/**
 * Starts a NodeWebSocketServer with sensible defaults for tests
 * @param overrides optional fetch and websocket handler overrides
 */
async function startTestServer(
  overrides: {
    readonly hostname?: string
    readonly fetch?: (
      request: Request,
      server: RuntimeWebSocketServer<Record<string, unknown>>,
    ) => Response | undefined | Promise<Response | undefined>
    readonly websocket?: Partial<
      RuntimeWebSocketHandler<Record<string, unknown>>
    >
  } = {},
): Promise<RuntimeWebSocketServer<Record<string, unknown>>> {
  const defaultHandler: RuntimeWebSocketHandler<Record<string, unknown>> = {
    /**
     * Payload limit
     */
    maxPayloadLength: 1024 * 1024,
    /**
     * Idle timeout disabled unless set
     */
    idleTimeout: 0,
    /**
     * Backpressure cap
     */
    backpressureLimit: 1024 * 1024,
    /**
     * Keep socket open past limit unless set
     */
    closeOnBackpressureLimit: false,
    /**
     * Compression off
     */
    perMessageDeflate: false,
    /**
     * Pings off unless set
     */
    sendPings: false,
    /**
     * Default open callback
     */
    open: (): void => undefined,
    /**
     * Default message callback
     */
    message: (): void => undefined,
    /**
     * Default close callback
     */
    close: (): void => undefined,
    ...overrides.websocket,
  }

  const server = await NodeWebSocketServer.start<Record<string, unknown>>({
    /**
     * Loopback interface
     */
    hostname: overrides.hostname ?? '127.0.0.1',
    /**
     * Ephemeral port
     */
    port: 0,
    /**
     * Upgrade gate
     */
    fetch:
      overrides.fetch ??
      ((
        request: Request,
        owner: RuntimeWebSocketServer<Record<string, unknown>>,
      ): Response | undefined => {
        if (owner.upgrade(request, { data: {} })) return undefined
        return new Response(null, { status: 400 })
      }),
    /**
     * WebSocket callbacks
     */
    websocket: defaultHandler,
  })
  servers.push(server)
  return server
}

describe('NodeWebSocketServer security and correctness', (): void => {
  test('rejects protocol-relative URIs and invalid Host headers with 400', async (): Promise<void> => {
    let fetchCalls = 0
    const server = await startTestServer({
      fetch: (): Response => {
        fetchCalls += 1
        return new Response('ok')
      },
    })

    const badRequests = [
      `GET //evil.example/ws HTTP/1.1\r\nHost: 127.0.0.1:${String(server.port)}\r\n\r\n`,
      `GET /\\evil.example/ws HTTP/1.1\r\nHost: 127.0.0.1:${String(server.port)}\r\n\r\n`,
      'GET /ws HTTP/1.1\r\nHost: user@evil.example\r\n\r\n',
      'GET /ws HTTP/1.1\r\nHost: evil.example/path\r\n\r\n',
      'GET /ws HTTP/1.1\r\nHost: \r\n\r\n',
      'GET /ws HTTP/1.1\r\nHost: first.example\r\nHost: second.example\r\n\r\n',
    ]

    for (const rawRequest of badRequests) {
      const response = await sendRawHttp(server.port, rawRequest)
      expect(response.startsWith('HTTP/1.1 400 ')).toBe(true)
    }

    expect(fetchCalls).toBe(0)
  })

  test('enforces RFC 6455 upgrade validation for HTTP/1.0, bodies and duplicate headers', async (): Promise<void> => {
    const server = await startTestServer()
    const key = validKey()

    const invalidUpgrades = [
      [
        'GET /ws HTTP/1.0',
        `Host: 127.0.0.1:${String(server.port)}`,
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Key: ${key}`,
        'Sec-WebSocket-Version: 13',
        '',
        '',
      ].join('\r\n'),
      [
        'GET /ws HTTP/1.1',
        `Host: 127.0.0.1:${String(server.port)}`,
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Key: ${key}`,
        'Sec-WebSocket-Version: 13',
        'Content-Length: 4',
        '',
        'body',
      ].join('\r\n'),
      [
        'GET /ws HTTP/1.1',
        `Host: 127.0.0.1:${String(server.port)}`,
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Key: ${key}`,
        `Sec-WebSocket-Key: ${validKey()}`,
        'Sec-WebSocket-Version: 13',
        '',
        '',
      ].join('\r\n'),
      [
        'GET /ws HTTP/1.1',
        `Host: 127.0.0.1:${String(server.port)}`,
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Key: ${key}`,
        'Sec-WebSocket-Version: 13',
        'Sec-WebSocket-Version: 13',
        '',
        '',
      ].join('\r\n'),
    ]

    for (const rawRequest of invalidUpgrades) {
      const response = await sendRawHttp(server.port, rawRequest)
      expect(response.startsWith('HTTP/1.1 400 ')).toBe(true)
    }
  })

  test('returns false from upgrade after a client disconnects during async fetch', async (): Promise<void> => {
    const gate = Promise.withResolvers<undefined>()
    const entered = Promise.withResolvers<undefined>()
    const result = Promise.withResolvers<boolean>()
    let opened = 0

    const server = await startTestServer({
      fetch: async (
        request: Request,
        owner: RuntimeWebSocketServer<Record<string, unknown>>,
      ): Promise<Response | undefined> => {
        entered.resolve(undefined)
        await gate.promise
        const upgraded = owner.upgrade(request, { data: {} })
        result.resolve(upgraded)
        return upgraded ? undefined : new Response(null, { status: 400 })
      },
      websocket: {
        open: (): void => {
          opened += 1
        },
      },
    })

    const socket = net.createConnection({
      /**
       * Localhost interface
       */
      host: '127.0.0.1',
      /**
       * Server port
       */
      port: server.port,
    })
    rawClients.push(socket)

    const closed = Promise.withResolvers<undefined>()
    socket.once('close', (): void => {
      closed.resolve(undefined)
    })
    socket.once('connect', (): void => {
      socket.write(
        [
          'GET /ws HTTP/1.1',
          `Host: 127.0.0.1:${String(server.port)}`,
          'Upgrade: websocket',
          'Connection: Upgrade',
          `Sec-WebSocket-Key: ${validKey()}`,
          'Sec-WebSocket-Version: 13',
          '',
          '',
        ].join('\r\n'),
      )
    })

    await entered.promise
    socket.destroy()
    await closed.promise
    await Bun.sleep(25)

    gate.resolve(undefined)
    expect(await result.promise).toBe(false)
    expect(opened).toBe(0)
  })

  test('strips reserved handshake headers and rejects invalid extra headers before 101', async (): Promise<void> => {
    let extraHeaders: RuntimeHeadersInit = {
      Upgrade: 'h2c',
      Connection: 'close',
      'Sec-WebSocket-Accept': 'spoofed',
      'X-Custom': 'allowed',
    }

    const server = await startTestServer({
      fetch: (
        request: Request,
        owner: RuntimeWebSocketServer<Record<string, unknown>>,
      ): Response | undefined => {
        if (owner.upgrade(request, { data: {}, headers: extraHeaders })) {
          return undefined
        }

        return new Response(null, { status: 400 })
      },
    })

    const handshake = await openRawWebSocket(server.port)
    expect(handshake.headersText.startsWith('HTTP/1.1 101 ')).toBe(true)
    expect(handshake.headersText).toContain('X-Custom: allowed')
    expect(handshake.headersText).not.toContain('h2c')
    expect(handshake.headersText).not.toContain('spoofed')
    expect(handshake.headersText).not.toContain('Connection: close')
    handshake.socket.destroy()

    extraHeaders = { 'X-Injected': 'bad\r\nEvil: 1' }
    const badReply = await sendRawHttp(
      server.port,
      [
        'GET /ws HTTP/1.1',
        `Host: 127.0.0.1:${String(server.port)}`,
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Key: ${validKey()}`,
        'Sec-WebSocket-Version: 13',
        '',
        '',
      ].join('\r\n'),
    )
    expect(badReply.startsWith('HTTP/1.1 500 ')).toBe(true)
    expect(badReply).not.toContain('101 Switching Protocols')
  })

  test('echoes an empty close frame and reports 1005 to the close handler', async (): Promise<void> => {
    const closeInfo = Promise.withResolvers<{
      readonly code: number
      readonly reason: string
    }>()

    const server = await startTestServer({
      websocket: {
        close: (
          _socket: RuntimeWebSocket<Record<string, unknown>>,
          code: number,
          reason: string,
        ): void => {
          closeInfo.resolve({ code, reason })
        },
      },
    })

    const { socket, trailing } = await openRawWebSocket(server.port)
    socket.write(maskedFrame(0x8, new Uint8Array(0)))

    const replyBytes = await readSocketBytes(socket, trailing, 2)
    const frames = decodeServerFrames(replyBytes)
    expect(frames.length).toBeGreaterThanOrEqual(1)
    expect(frames[0]?.opcode).toBe(0x8)
    expect(frames[0]?.payload.byteLength).toBe(0)

    const closed = await closeInfo.promise
    expect(closed.code).toBe(1005)
    expect(closed.reason).toBe('')
  })

  test('sends CorruptedFrameError status codes 1009 and 1007 on wire errors', async (): Promise<void> => {
    const server = await startTestServer({
      websocket: {
        maxPayloadLength: 200,
      },
    })

    const oversized = await openRawWebSocket(server.port)
    oversized.socket.write(maskedFrame(0x2, new Uint8Array(250)))
    const oversizedBytes = await readSocketBytes(
      oversized.socket,
      oversized.trailing,
      4,
    )
    const oversizedFrames = decodeServerFrames(oversizedBytes)
    const oversizedCode =
      oversizedFrames[0] !== undefined &&
      oversizedFrames[0].payload.byteLength >= 2
        ? ((oversizedFrames[0].payload[0] ?? 0) << 8) |
          (oversizedFrames[0].payload[1] ?? 0)
        : 0
    expect(oversizedFrames[0]?.opcode).toBe(0x8)
    expect(oversizedCode).toBe(1009)

    const badUtf8 = await openRawWebSocket(server.port)
    badUtf8.socket.write(maskedFrame(0x1, new Uint8Array([0xff, 0xfe, 0xfd])))
    const utf8Bytes = await readSocketBytes(badUtf8.socket, badUtf8.trailing, 4)
    const utf8Frames = decodeServerFrames(utf8Bytes)
    const utf8Code =
      utf8Frames[0] !== undefined && utf8Frames[0].payload.byteLength >= 2
        ? ((utf8Frames[0].payload[0] ?? 0) << 8) |
          (utf8Frames[0].payload[1] ?? 0)
        : 0
    expect(utf8Frames[0]?.opcode).toBe(0x8)
    expect(utf8Code).toBe(1007)
  })

  test('enforces backpressureLimit inside synchronous message handlers', async (): Promise<void> => {
    const closed = Promise.withResolvers<number>()
    const sendResults: number[] = []

    const server = await startTestServer({
      websocket: {
        backpressureLimit: 128,
        closeOnBackpressureLimit: true,
        message: (socket: RuntimeWebSocket<Record<string, unknown>>): void => {
          sendResults.push(socket.sendBinary(new Uint8Array(100)))
          sendResults.push(socket.sendBinary(new Uint8Array(100)))
        },
        close: (
          _socket: RuntimeWebSocket<Record<string, unknown>>,
          code: number,
        ): void => {
          closed.resolve(code)
        },
      },
    })

    const { socket } = await openRawWebSocket(server.port)
    socket.write(maskedFrame(0x1, new TextEncoder().encode('go')))

    expect(await closed.promise).toBe(1008)
    expect(sendResults).toEqual([100, 0])
  })

  test('publishes pre-encoded frames and returns -1 under subscriber backpressure', async (): Promise<void> => {
    const sockets: RuntimeWebSocket<Record<string, unknown>>[] = []
    const ready = Promise.withResolvers<undefined>()

    const server = await startTestServer({
      websocket: {
        open: (socket: RuntimeWebSocket<Record<string, unknown>>): void => {
          socket.subscribe('room')
          sockets.push(socket)
          if (sockets.length === 2) ready.resolve(undefined)
        },
      },
    })

    const first = await openRawWebSocket(server.port)
    const second = await openRawWebSocket(server.port)
    await ready.promise

    const payloadText = 'x'.repeat(200)
    const firstSocket = sockets[0]
    expect(firstSocket).toBeDefined()
    const published = firstSocket?.publish('room', payloadText) ?? 0
    expect(published).toBe(200)

    const received = await readSocketBytes(second.socket, second.trailing, 204)
    const frames = decodeServerFrames(received)
    expect(frames[0]?.opcode).toBe(0x1)
    expect(new TextDecoder().decode(frames[0]?.payload)).toBe(payloadText)

    first.socket.pause()
    second.socket.pause()
    const largeChunk = new Uint8Array(32 * 1024)
    let hitBackpressure = false
    for (let index = 0; index < 32; index++) {
      const result = server.publish('room', largeChunk)
      if (result < 0) {
        hitBackpressure = true
        break
      }
    }

    expect(hitBackpressure).toBe(true)
  })

  test('extends lazy idle timeout on traffic and closes idle sockets with 1001', async (): Promise<void> => {
    const closed = Promise.withResolvers<{
      readonly code: number
      readonly at: number
    }>()

    const server = await startTestServer({
      websocket: {
        idleTimeout: 0.2,
        sendPings: false,
        close: (
          _socket: RuntimeWebSocket<Record<string, unknown>>,
          code: number,
        ): void => {
          closed.resolve({ code, at: performance.now() })
        },
      },
    })

    const start = performance.now()
    const { socket } = await openRawWebSocket(server.port)

    await Bun.sleep(100)
    socket.write(maskedFrame(0x1, new TextEncoder().encode('keepalive')))

    const result = await closed.promise
    expect(result.code).toBe(1001)
    expect(result.at - start).toBeGreaterThanOrEqual(250)
  })
})
