import * as net from 'node:net'
import { afterEach, describe, expect, test } from 'bun:test'
import { randomBytes } from 'node:crypto'

import { NodeWebSocketServer } from '../../../src/websocket/node/index.ts'
import type {
  RuntimeHeadersInit,
  RuntimeWebSocket,
  RuntimeWebSocketHandler,
  RuntimeWebSocketServer,
} from '../../../src/runtime/types/index.ts'
import {
  UpgradeGate,
  type UpgradeVerdict,
} from '../../../src/websocket/gate/index.ts'
import type { WebSocketState } from '../../../src/websocket/transport/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'

const servers: RuntimeWebSocketServer<unknown>[] = []
const rawClients: net.Socket[] = []

afterEach((): void => {
  while (rawClients.length > 0) {
    rawClients.pop()?.destroy()
  }

  while (servers.length > 0) {
    void servers.pop()?.stop(true)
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
    readonly onError?: (error: unknown) => void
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
    ...(overrides.onError === undefined ? {} : { onError: overrides.onError }),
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

  test('reports callback faults, closing with 1011, and a lost peer with 1006', async (): Promise<void> => {
    const errors: string[] = []
    const codes: number[] = []
    let closed = Promise.withResolvers<undefined>()
    const server = await startTestServer({
      fetch: (
        request: Request,
        owner: RuntimeWebSocketServer<Record<string, unknown>>,
      ): Response | undefined => {
        if (request.url.endsWith('/broken')) throw new Error('Gate broke')
        if (owner.upgrade(request, { data: {} })) return undefined

        return new Response(null, { status: 400 })
      },
      websocket: {
        message: (): void => {
          throw new Error('Handler broke')
        },
        close: (
          _socket: RuntimeWebSocket<Record<string, unknown>>,
          code: number,
        ): void => {
          codes.push(code)
          closed.resolve(undefined)
        },
      },
      onError: (error: unknown): void => {
        errors.push(String(error))
      },
    })

    const response = await sendRawHttp(
      server.port,
      'GET /broken HTTP/1.1\r\nHost: x\r\n\r\n',
    )
    const faulty = await openRawWebSocket(server.port)
    faulty.socket.write(maskedFrame(0x1, new TextEncoder().encode('go')))
    const frames = decodeServerFrames(
      await readSocketBytes(faulty.socket, faulty.trailing, 4),
    )
    await closed.promise

    closed = Promise.withResolvers<undefined>()
    const lost = await openRawWebSocket(server.port)
    lost.socket.resetAndDestroy()
    await closed.promise

    expect(response.startsWith('HTTP/1.1 500')).toBe(true)
    expect(frames[0]?.payload).toEqual(new Uint8Array([0x03, 0xf3]))
    expect(codes).toEqual([1011, 1006])
    expect(errors).toEqual(['Error: Gate broke', 'Error: Handler broke'])
  })

  test('joins a message split into thousands of fragments', async (): Promise<void> => {
    const count = 4000
    const received = Promise.withResolvers<string | Uint8Array>()
    const server = await startTestServer({
      websocket: {
        message: (
          _socket: RuntimeWebSocket<Record<string, unknown>>,
          message: string | Uint8Array,
        ): void => {
          received.resolve(message)
        },
        close: (): void => {
          received.reject(new Error('Socket closed'))
        },
      },
    })

    const { socket } = await openRawWebSocket(server.port)
    const fragments = Array.from({ length: count }, (_, index): Uint8Array => {
      const frame = maskedFrame(index === 0 ? 0x2 : 0x0, new Uint8Array([7]))
      if (index < count - 1) frame[0] = (frame[0] ?? 0) & 0x7f
      return frame
    })
    socket.write(Buffer.concat(fragments))

    expect(await received.promise).toEqual(new Uint8Array(count).fill(7))
  })

  test('fires drain after sends that reported backpressure', async (): Promise<void> => {
    const results: number[] = []
    const opened =
      Promise.withResolvers<RuntimeWebSocket<Record<string, unknown>>>()
    let drained = Promise.withResolvers<undefined>()

    const server = await startTestServer({
      websocket: {
        open: (socket: RuntimeWebSocket<Record<string, unknown>>): void => {
          opened.resolve(socket)
        },
        message: (socket: RuntimeWebSocket<Record<string, unknown>>): void => {
          results.push(socket.sendBinary(new Uint8Array(100_000)))
        },
        drain: (): void => {
          drained.resolve(undefined)
        },
      },
    })

    const { socket: client } = await openRawWebSocket(server.port)
    client.resume()
    client.write(maskedFrame(0x1, new TextEncoder().encode('go')))
    await drained.promise

    drained = Promise.withResolvers<undefined>()
    const socket = await opened.promise
    results.push(socket.sendBinary(new Uint8Array(40_000)))
    results.push(socket.sendBinary(new Uint8Array(40_000)))
    await drained.promise

    expect(results).toEqual([-1, 40_000, -1])
  })

  test('queues up to backpressureLimit and refuses sends beyond it', async (): Promise<void> => {
    const size = 5 * 1024 * 1024
    const opened =
      Promise.withResolvers<RuntimeWebSocket<Record<string, unknown>>>()
    const drained = Promise.withResolvers<undefined>()

    const server = await startTestServer({
      websocket: {
        backpressureLimit: 2 * size,
        open: (socket: RuntimeWebSocket<Record<string, unknown>>): void => {
          socket.subscribe('room')
          opened.resolve(socket)
        },
        drain: (): void => {
          drained.resolve(undefined)
        },
      },
    })

    const client = await openRawWebSocket(server.port)
    client.socket.pause()
    const socket = await opened.promise
    expect(server.publish('room', new Uint8Array(size))).toBe(-1)

    let accepted = 1
    while (accepted < 20 && socket.sendBinary(new Uint8Array(size)) !== 0) {
      accepted += 1
      await Bun.sleep(1)
    }

    expect(accepted).toBeLessThan(20)
    expect(socket.readyState).toBe(1)

    const received = readSocketBytes(
      client.socket,
      client.trailing,
      accepted * (size + 10),
    )
    client.socket.resume()
    const frames = decodeServerFrames(await received)
    await drained.promise

    expect(frames.map((frame): number => frame.payload.byteLength)).toEqual(
      new Array<number>(accepted).fill(size),
    )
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

  test('keeps published frames in order with direct sends, joins and closes', async (): Promise<void> => {
    const sockets: RuntimeWebSocket<Record<string, unknown>>[] = []
    const opened = [
      Promise.withResolvers<undefined>(),
      Promise.withResolvers<undefined>(),
      Promise.withResolvers<undefined>(),
    ]

    const server = await startTestServer({
      websocket: {
        open: (socket: RuntimeWebSocket<Record<string, unknown>>): void => {
          sockets.push(socket)
          opened[sockets.length - 1]?.resolve(undefined)
        },
      },
    })

    const clients = []
    for (const entry of opened) {
      clients.push(await openRawWebSocket(server.port))
      await entry.promise
    }

    const [first, second, late] = sockets
    for (const socket of [first, second]) {
      socket?.subscribe('room')
      socket?.subscribe('other')
    }

    const expected = [
      ['a', 'b', 'c', 'direct', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k'],
      ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i'],
      ['f', 'g', 'i', 'j', 'k', 'l'],
    ]
    const reads = clients.map((client, index): Promise<Uint8Array> => {
      const texts = expected[index] ?? []
      const size = texts.join('').length + texts.length * 2
      return readSocketBytes(client.socket, client.trailing, size)
    })

    const results = ['a', 'b', 'c'].map((text: string): number =>
      server.publish('room', text),
    )
    first?.sendText('direct')
    results.push(server.publish('room', 'd'), server.publish('room', 'e'))
    late?.subscribe('room')
    results.push(server.publish('room', 'f'), server.publish('room', 'g'))
    results.push(server.publish('other', 'h'), server.publish('room', 'i'))
    second?.unsubscribe('room')
    results.push(server.publish('room', 'j'), server.publish('room', 'k'))
    results.push(first?.publish('room', 'l') ?? 0)
    first?.close(1000, '')

    const received = (await Promise.all(reads)).map((bytes): string[] =>
      decodeServerFrames(bytes)
        .filter((frame): boolean => frame.opcode === 0x1)
        .map((frame): string => new TextDecoder().decode(frame.payload)),
    )

    expect(received).toEqual(expected)
    expect(results).toEqual([2, 2, 2, 2, 2, 3, 3, 2, 3, 2, 2, 1])
  })

  test('tells the publisher about backpressure from frames sent in one turn', async (): Promise<void> => {
    const opened = Promise.withResolvers<undefined>()
    let count = 0

    const server = await startTestServer({
      websocket: {
        open: (socket: RuntimeWebSocket<Record<string, unknown>>): void => {
          socket.subscribe('room')
          count += 1
          if (count === 2) opened.resolve(undefined)
        },
      },
    })

    const clients = [
      await openRawWebSocket(server.port),
      await openRawWebSocket(server.port),
    ]
    await opened.promise

    const reads = clients.map((client): Promise<Uint8Array> =>
      readSocketBytes(client.socket, client.trailing, 80 * 1004),
    )
    const results: number[] = []
    for (let index = 0; index < 80; index++) {
      results.push(server.publish('room', new Uint8Array(1000).fill(index)))
    }

    expect(results.indexOf(-1)).toBe(65)
    for (const bytes of await Promise.all(reads)) {
      expect(
        decodeServerFrames(bytes).map((frame): number | undefined =>
          frame.payload.at(-1),
        ),
      ).toEqual(Array.from({ length: 80 }, (_, index): number => index))
    }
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

  test('releases UpgradeGate slots on invalid headers and disconnect after upgrade', async (): Promise<void> => {
    let injectBadHeader = true
    let delayAfterUpgrade = false
    const disconnectGate = Promise.withResolvers<undefined>()
    const upgradedAfterHook = Promise.withResolvers<undefined>()
    const closedCount = { value: 0 }

    const gate = new UpgradeGate({
      /**
       * Upgrade path
       */
      path: '/ws',
      /**
       * Single connection slot to detect leaks
       */
      maxConnections: 1,
      /**
       * Single connection slot per address
       */
      maxConnectionsPerAddress: 1,
      /**
       * Inject invalid header on first attempt
       */
      upgrade: (): UpgradeVerdict => {
        if (injectBadHeader) {
          return {
            accept: true,
            headers: { 'X-Injected': 'bad\r\nEvil: 1' },
          }
        }

        return { accept: true }
      },
      /**
       * Capture logs quietly
       */
      logger: new MemoryLogger(),
    })

    const server = await NodeWebSocketServer.start<WebSocketState>({
      /**
       * Loopback interface
       */
      hostname: '127.0.0.1',
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Run UpgradeGate and optionally delay before returning
       */
      fetch: async (
        request: Request,
        owner: RuntimeWebSocketServer<WebSocketState>,
      ): Promise<Response | undefined> => {
        const result = await gate.handle(request, owner)
        if (delayAfterUpgrade && result === undefined) {
          upgradedAfterHook.resolve(undefined)
          await disconnectGate.promise
        }

        return result
      },
      /**
       * Release gate slot on close
       */
      websocket: {
        /**
         * Payload limit
         */
        maxPayloadLength: 64 * 1024,
        /**
         * Idle timeout disabled
         */
        idleTimeout: 0,
        /**
         * Backpressure cap
         */
        backpressureLimit: 1024 * 1024,
        /**
         * Keep open on backpressure
         */
        closeOnBackpressureLimit: false,
        /**
         * Deflate off
         */
        perMessageDeflate: false,
        /**
         * Pings off
         */
        sendPings: false,
        /**
         * Empty open callback
         */
        open: (): void => undefined,
        /**
         * Empty message callback
         */
        message: (): void => undefined,
        /**
         * Free the UpgradeGate slot
         */
        close: (socket: RuntimeWebSocket<WebSocketState>): void => {
          closedCount.value += 1
          gate.release(socket.data.address)
        },
      },
    })
    servers.push(server)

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

    injectBadHeader = false
    delayAfterUpgrade = true

    const doomed = net.createConnection({
      /**
       * Loopback interface
       */
      host: '127.0.0.1',
      /**
       * Server port
       */
      port: server.port,
    })
    rawClients.push(doomed)
    const doomedClosed = Promise.withResolvers<undefined>()
    doomed.once('close', (): void => {
      doomedClosed.resolve(undefined)
    })
    doomed.once('connect', (): void => {
      doomed.write(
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

    await upgradedAfterHook.promise
    doomed.destroy()
    await doomedClosed.promise
    await Bun.sleep(20)
    disconnectGate.resolve(undefined)
    await Bun.sleep(20)

    expect(closedCount.value).toBe(1)

    delayAfterUpgrade = false
    const healthy = await openRawWebSocket(server.port)
    expect(healthy.headersText.startsWith('HTTP/1.1 101 ')).toBe(true)
    healthy.socket.destroy()
  })

  test('delivers pipelined frames after open and handles pipelined close cleanly', async (): Promise<void> => {
    const textEvents: string[] = []
    const closeEvents: string[] = []
    const textReceived = Promise.withResolvers<string>()
    const closeReceived = Promise.withResolvers<number>()
    let nextKind = 'text'

    const server = await startTestServer({
      fetch: (
        request: Request,
        owner: RuntimeWebSocketServer<Record<string, unknown>>,
      ): Response | undefined => {
        if (owner.upgrade(request, { data: { kind: nextKind } })) {
          return undefined
        }

        return new Response(null, { status: 400 })
      },
      websocket: {
        open: (socket: RuntimeWebSocket<Record<string, unknown>>): void => {
          socket.data['opened'] = true
          const log = socket.data['kind'] === 'close' ? closeEvents : textEvents
          log.push('open')
        },
        message: (
          socket: RuntimeWebSocket<Record<string, unknown>>,
          message: string | Uint8Array,
        ): void => {
          const log = socket.data['kind'] === 'close' ? closeEvents : textEvents
          log.push(
            `message:${String(socket.data['opened'] === true)}:${String(message)}`,
          )
          if (typeof message === 'string') textReceived.resolve(message)
        },
        close: (
          socket: RuntimeWebSocket<Record<string, unknown>>,
          code: number,
        ): void => {
          const log = socket.data['kind'] === 'close' ? closeEvents : textEvents
          log.push(
            `close:${String(socket.data['opened'] === true)}:${String(code)}`,
          )
          if (socket.data['kind'] === 'close') closeReceived.resolve(code)
        },
      },
    })

    const sendPipelined = (frame: Uint8Array): net.Socket => {
      const socket = net.createConnection({
        /**
         * Loopback interface
         */
        host: '127.0.0.1',
        /**
         * Server port
         */
        port: server.port,
      })
      rawClients.push(socket)
      const head = Buffer.from(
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
      socket.once('connect', (): void => {
        socket.write(Buffer.concat([head, Buffer.from(frame)]))
      })
      return socket
    }

    const maskSafeFrame = (opcode: number, payload: Uint8Array): Uint8Array => {
      const mask = new Uint8Array([0x21, 0x22, 0x23, 0x24])
      const frame = new Uint8Array(6 + payload.byteLength)
      frame[0] = 0x80 | opcode
      frame[1] = 0x80 | payload.byteLength
      frame.set(mask, 2)
      for (let index = 0; index < payload.byteLength; index++) {
        frame[6 + index] = (payload[index] ?? 0) ^ (mask[index & 3] ?? 0)
      }

      return frame
    }

    const first = sendPipelined(
      maskSafeFrame(0x1, new TextEncoder().encode('pipelined')),
    )
    expect(await textReceived.promise).toBe('pipelined')
    expect(textEvents[0]).toBe('open')
    expect(textEvents[1]).toBe('message:true:pipelined')
    first.destroy()

    nextKind = 'close'
    sendPipelined(maskSafeFrame(0x8, new Uint8Array([0x03, 0xe8])))
    expect(await closeReceived.promise).toBe(1000)
    expect(closeEvents).toEqual(['open', 'close:true:1000'])
  })

  test('enforces backpressureLimit on ping floods and flushes cork synchronously', async (): Promise<void> => {
    const closed = Promise.withResolvers<number>()
    const server = await startTestServer({
      websocket: {
        backpressureLimit: 128,
        closeOnBackpressureLimit: true,
        close: (
          _socket: RuntimeWebSocket<Record<string, unknown>>,
          code: number,
        ): void => {
          closed.resolve(code)
        },
      },
    })

    const { socket } = await openRawWebSocket(server.port)
    const burst = Buffer.concat(
      Array.from({ length: 10 }, (): Buffer =>
        Buffer.from(maskedFrame(0x9, new Uint8Array(64))),
      ),
    )
    socket.write(burst)
    expect(await closed.promise).toBe(1008)

    const corkServer = await startTestServer({
      websocket: {
        open: (ws: RuntimeWebSocket<Record<string, unknown>>): void => {
          ws.cork((): void => {
            ws.sendText('hello')
            ws.sendBinary(new Uint8Array([1, 2, 3]))
          })
        },
      },
    })

    const corkClient = await openRawWebSocket(corkServer.port)
    const wire = await readSocketBytes(
      corkClient.socket,
      corkClient.trailing,
      12,
    )
    const frames = decodeServerFrames(wire)
    expect(frames.length).toBe(2)
    expect(frames[0]?.opcode).toBe(0x1)
    expect(new TextDecoder().decode(frames[0]?.payload)).toBe('hello')
    expect(frames[1]?.opcode).toBe(0x2)
    expect(frames[1]?.payload).toEqual(new Uint8Array([1, 2, 3]))
  })

  test('gives each fragmented binary message its own backing buffer and copying slice', async (): Promise<void> => {
    const received: Uint8Array[] = []
    const done = Promise.withResolvers<undefined>()
    const server = await startTestServer({
      websocket: {
        message: (
          _ws: RuntimeWebSocket<Record<string, unknown>>,
          message: string | Uint8Array,
        ): void => {
          if (message instanceof Uint8Array) {
            received.push(message)
            if (received.length === 2) done.resolve(undefined)
          }
        },
      },
    })

    const maskedPart = (firstByte: number, payload: Uint8Array): Uint8Array => {
      const key = new Uint8Array([0x11, 0x22, 0x33, 0x44])
      const frame = new Uint8Array(6 + payload.byteLength)
      frame[0] = firstByte
      frame[1] = 0x80 | payload.byteLength
      frame.set(key, 2)
      for (let index = 0; index < payload.byteLength; index++) {
        frame[6 + index] = (payload[index] ?? 0) ^ (key[index & 3] ?? 0)
      }

      return frame
    }

    const firstClient = await openRawWebSocket(server.port)
    const secondClient = await openRawWebSocket(server.port)

    firstClient.socket.write(
      Buffer.concat([
        Buffer.from(maskedPart(0x02, new Uint8Array([1, 2]))),
        Buffer.from(maskedPart(0x80, new Uint8Array([3, 4]))),
      ]),
    )
    secondClient.socket.write(
      Buffer.concat([
        Buffer.from(maskedPart(0x02, new Uint8Array([5, 6]))),
        Buffer.from(maskedPart(0x80, new Uint8Array([7, 8]))),
      ]),
    )

    await done.promise
    firstClient.socket.destroy()
    secondClient.socket.destroy()

    const first = received[0]
    const second = received[1]
    if (first === undefined || second === undefined) {
      throw new Error('Missing fragmented messages')
    }

    expect(first.buffer === second.buffer).toBe(false)
    expect(first.byteOffset).toBe(0)
    expect(first.buffer.byteLength).toBe(first.byteLength)
    expect(second.byteOffset).toBe(0)
    expect(second.buffer.byteLength).toBe(second.byteLength)

    const copy = first.slice()
    copy[0] = 99
    expect(first[0]).not.toBe(99)
  })
})
