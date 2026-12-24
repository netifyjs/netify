import * as net from 'node:net'
import { afterEach, describe, expect, test } from 'bun:test'
import { createHmac } from 'node:crypto'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { gunzipSync, zstdDecompressSync } from 'node:zlib'

import { ServerBootstrap } from '../../src/tcp/server/bootstrap/index.ts'
import type { ServerChannel } from '../../src/tcp/listener/channel/index.ts'
import { BunSocketBuffers } from '../../src/runtime/bun/buffers/index.ts'
import {
  BunRuntime,
  NodeRuntime,
  Runtime,
  RuntimeBytesHelper,
  type RuntimeAdapter,
  type RuntimeListener,
  type RuntimeSocket,
  type RuntimeUdpSocket,
  type RuntimeWebSocket,
  type RuntimeWebSocketServer,
} from '../../src/runtime/index.ts'
import { createCertificate } from '../fixtures/certificate/index.ts'
import { caught } from '../fixtures/rejection/index.ts'
import { EchoHandler } from '../fixtures/handlers/index.ts'

const listeners: RuntimeListener[] = []
const bootstrapServers: ServerChannel[] = []
const rawSockets: net.Socket[] = []
const udpSockets: RuntimeUdpSocket[] = []
const wsServers: RuntimeWebSocketServer<unknown>[] = []
const tempDirs: string[] = []

afterEach((): void => {
  Runtime.reset()

  while (rawSockets.length > 0) {
    rawSockets.pop()?.destroy()
  }

  while (bootstrapServers.length > 0) {
    void bootstrapServers.pop()?.close()
  }

  while (wsServers.length > 0) {
    void wsServers.pop()?.stop(true)
  }

  while (listeners.length > 0) {
    void listeners.pop()?.stop(true)
  }

  while (udpSockets.length > 0) {
    udpSockets.pop()?.close()
  }

  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()
    if (dir !== undefined) rmSync(dir, { recursive: true, force: true })
  }
})

/**
 * Builds 100 ASCII and Unicode strings for xxHash32 checks
 */
function hashInputs(): string[] {
  const inputs: string[] = [
    '',
    'a',
    'ab',
    'abc',
    'abcd',
    'hello',
    'netify:shard:0',
    'héllo 🚀',
    '日本語テスト文字列',
    '🎮🕹️👾⚔️🛡️',
  ]

  for (let length = 1; length <= 70; length++) {
    inputs.push('x'.repeat(length) + String(length))
  }

  for (let index = 0; index < 20; index++) {
    inputs.push(`player:${String(index * 997)}:${'é'.repeat((index % 7) + 1)}`)
  }

  return inputs
}

/**
 * Waits for a WebSocket client to open and collect messages
 * @param url WebSocket endpoint URL
 */
function openWebSocket(url: string): Promise<{
  readonly socket: WebSocket
  nextMessage(): Promise<string | Uint8Array>
}> {
  const queue: (string | Uint8Array)[] = []
  const waiters: ((value: string | Uint8Array) => void)[] = []

  return new Promise<{
    readonly socket: WebSocket
    nextMessage(): Promise<string | Uint8Array>
  }>((resolve, reject): void => {
    const socket = new WebSocket(url)
    socket.binaryType = 'arraybuffer'

    socket.addEventListener('message', (event: MessageEvent<unknown>): void => {
      const payload: string | Uint8Array =
        typeof event.data === 'string'
          ? event.data
          : new Uint8Array(event.data as ArrayBuffer)
      const waiter = waiters.shift()
      if (waiter !== undefined) {
        waiter(payload)
        return
      }

      queue.push(payload)
    })

    socket.addEventListener('open', (): void => {
      resolve({
        socket,
        nextMessage: (): Promise<string | Uint8Array> => {
          const ready = queue.shift()
          if (ready !== undefined) return Promise.resolve(ready)

          return new Promise<string | Uint8Array>((resolveMessage): void => {
            waiters.push(resolveMessage)
          })
        },
      })
    })

    socket.addEventListener('error', (): void => {
      reject(new Error('WebSocket failed to open'))
    })
  })
}

describe.skipIf(!Runtime.isBun)('Runtime registry', (): void => {
  test('auto-detects Bun and supports swapping and resetting adapters', (): void => {
    expect(Runtime.isBun).toBe(true)
    expect(Runtime.current.name).toBe('bun')
    expect(Runtime.bun()).toBeInstanceOf(BunRuntime)
    expect(Runtime.node()).toBeInstanceOf(NodeRuntime)

    const node = Runtime.node()
    Runtime.use(node)
    expect(Runtime.current).toBe(node)
    expect(Runtime.current.name).toBe('node')

    Runtime.reset()
    expect(Runtime.current.name).toBe('bun')
  })
})

describe('RuntimeBytesHelper', (): void => {
  test('slices, writes and copies bytes across plain and offset Uint8Arrays', (): void => {
    const helper = RuntimeBytesHelper.shared
    const raw = new Uint8Array([0, 0, 104, 101, 108, 108, 111, 0])
    const sub = raw.subarray(2, 7)

    expect(helper.utf8Slice(sub, 0, 5)).toBe('hello')
    expect(helper.latin1Slice(sub, 1, 4)).toBe('ell')

    const target = new Uint8Array(12)
    const written = helper.utf8Write(target, 'world', 2, 5)
    expect(written).toBe(5)
    expect(helper.utf8Slice(target, 2, 7)).toBe('world')

    const copied = helper.copyRange(sub, target, 7, 0, 5)
    expect(copied).toBe(5)
    expect(helper.utf8Slice(target, 2, 12)).toBe('worldhello')
  })

  test('encodes and strictly decodes base64 including fallback validation', (): void => {
    const helper = RuntimeBytesHelper.shared
    const payload = new Uint8Array([0, 1, 2, 250, 251, 252, 253, 254, 255])
    const encoded = helper.toBase64(payload)

    expect(helper.fromBase64(encoded)).toEqual(payload)
    expect(RuntimeBytesHelper.decodeBase64Fallback(encoded)).toEqual(payload)
    expect(RuntimeBytesHelper.decodeBase64Fallback('')).toEqual(
      new Uint8Array(0),
    )
    expect(RuntimeBytesHelper.decodeBase64Fallback('aGVs bG8')).toEqual(
      new TextEncoder().encode('hello'),
    )

    expect((): Uint8Array =>
      RuntimeBytesHelper.decodeBase64Fallback('!!!'),
    ).toThrow()
    expect((): Uint8Array =>
      RuntimeBytesHelper.decodeBase64Fallback('a'),
    ).toThrow()
    expect((): Uint8Array =>
      RuntimeBytesHelper.decodeBase64Fallback('a==='),
    ).toThrow()
    expect((): Uint8Array =>
      RuntimeBytesHelper.decodeBase64Fallback('aGVs=G8='),
    ).toThrow()
    expect((): Uint8Array =>
      RuntimeBytesHelper.decodeBase64Fallback('ab='),
    ).toThrow()
  })

  test.skipIf(!Runtime.isBun)(
    'matches Bun.hash.xxHash32 across 100 ASCII and Unicode inputs',
    (): void => {
      const bun = Runtime.bun()
      const node = Runtime.node()
      const inputs = hashInputs()
      expect(inputs.length).toBe(100)

      for (const input of inputs) {
        expect(node.xxHash32(input)).toBe(bun.xxHash32(input))
      }

      const boundaryInputs = [
        '0123456789abcdef',
        '0123456789abcdef\u0080',
        '0123456789abcdef123\u0080',
        '0123456789abcdef1234\u0080',
        '\u00800123456789abcdef',
        'a'.repeat(32),
        'a'.repeat(35) + 'é',
      ]
      for (const input of boundaryInputs) {
        expect(node.xxHash32(input)).toBe(bun.xxHash32(input))
      }
    },
  )

  test('skips CDATA and comments during Node XML declaration checks', (): void => {
    const node = Runtime.node()

    expect((): unknown =>
      node.parseXml('<!-- <![CDATA[ --> <!DOCTYPE root> <!-- ]]> --><root/>'),
    ).toThrow('XML declarations are not allowed')

    try {
      node.parseXml('<root><![CDATA[<!DOCTYPE html>]]></root>')
    } catch (error) {
      expect(error).toBeInstanceOf(Error)
      expect((error as Error).message).not.toBe(
        'XML declarations are not allowed',
      )
    }
  })

  test.skipIf(!Runtime.isBun)(
    'sizes Bun socket buffers and checks descriptors and sizes',
    async (): Promise<void> => {
      const socket = await Bun.udpSocket({ hostname: '127.0.0.1' })
      const granted =
        'fd' in socket && typeof socket.fd === 'number'
          ? BunSocketBuffers.of(socket.fd).resize('receive', 65_536)
          : 0
      socket.close()

      expect(granted).toBe(65_536)
      expect((): number =>
        BunSocketBuffers.of(-1).resize('receive', 1024),
      ).toThrow(RangeError)
      expect((): number => BunSocketBuffers.of(1).resize('receive', 0)).toThrow(
        RangeError,
      )
      expect((): number =>
        BunSocketBuffers.of(1).resize('send', 0x80000000),
      ).toThrow(RangeError)
    },
  )
})

const adapters: readonly RuntimeAdapter[] = Runtime.isBun
  ? [new BunRuntime(), new NodeRuntime()]
  : [new NodeRuntime()]

for (const adapter of adapters) {
  describe(`${adapter.name} runtime adapter`, (): void => {
    test('parses XML and turns away what is not well formed', (): void => {
      const read = (text: string): string => {
        try {
          return JSON.stringify(adapter.parseXml(text))
        } catch {
          return 'refused'
        }
      }

      expect(
        [
          '<?xml version="1.0"?>\n<a b="1"><c>x</c><c>&#121;<![CDATA[<]]></c></a>',
          '<a> <!-- note --><b/>\r\n</a>',
          '\ufeff<a><!--->--><?p a>b?>&#128;</a>',
          '<a b="x\ty&#10;"> </a>',
        ].map(read),
      ).toEqual([
        '{"a":{"@b":"1","c":["x","y<"]}}',
        '{"a":{"b":""}}',
        '{"a":"\u0080"}',
        '{"a":{"@b":"x y\\n","#text":" "}}',
      ])
      expect<unknown>(adapter.parseXml('<a>\u00a0<b/> </a>')).toEqual({
        a: { '#text': '\u00a0', b: '' },
      })
      expect(
        [
          '',
          '<a>',
          '<a/><b/>',
          '<a b/>',
          '<a b="1" b="2"/>',
          '<a>&nbsp;</a>',
          '<a>\u0001</a>',
          '<a>&#0;</a>',
          '<a>]]></a>',
          '<a></a\ufeff>',
          '<a/><![CDATA[ ]]>',
          ' <?xml version="1.0"?><a/>',
          '<!DOCTYPE a><a/>',
          '<constructor/>',
        ]
          .map(read)
          .filter((result: string): boolean => result !== 'refused'),
      ).toEqual([])
    })

    test('compresses with Zstandard and gzip, hashes SHA-1 and HMAC-SHA256', (): void => {
      const sample = new TextEncoder().encode(
        'netify runtime compression test '.repeat(20),
      )

      const zstdDefault = adapter.zstdCompressSync(sample)
      expect(new Uint8Array(zstdDecompressSync(zstdDefault))).toEqual(sample)

      const zstdLeveled = adapter.zstdCompressSync(sample, 3)
      expect(new Uint8Array(zstdDecompressSync(zstdLeveled))).toEqual(sample)

      const gzipDefault = adapter.gzipCompressSync(sample)
      expect(new Uint8Array(gunzipSync(gzipDefault))).toEqual(sample)

      const gzipLeveled = adapter.gzipCompressSync(sample, 6)
      expect(new Uint8Array(gunzipSync(gzipLeveled))).toEqual(sample)

      expect(adapter.sha1Base64('hello')).toBe('qvTGHdzF6KLavt4PO0gs2a6pQ00=')
      expect(adapter.sha1Hex('hello')).toBe(
        'aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d',
      )

      const hmac = adapter.hmacSha256('secret', ['part1:', 'part2'])
      expect(hmac.byteLength).toBe(32)
      expect(Buffer.from(hmac).toString('hex')).toBe(
        createHmac('sha256', 'secret').update('part1:part2').digest('hex'),
      )

      const target32 = new Uint8Array(32)
      const view32 = adapter.hmacSha256Into(
        'secret',
        ['part1:', 'part2'],
        target32,
      )
      expect(view32).toEqual(hmac)

      const target64 = new Uint8Array(64)
      const view64 = adapter.hmacSha256Into(
        'secret',
        ['part1:', 'part2'],
        target64,
      )
      expect(view64).toEqual(hmac)

      const expectedEmpty =
        '4352b26e33fe0d769a8922a6ba29004109f01688e26acc9e6cb347e5a5afc4da'
      for (const emptyKey of ['', new Uint8Array(0)]) {
        const emptyDigest = adapter.hmacSha256(emptyKey, ['hello'])
        expect(Buffer.from(emptyDigest).toString('hex')).toBe(expectedEmpty)

        const into32 = new Uint8Array(32)
        expect(
          Buffer.from(
            adapter.hmacSha256Into(emptyKey, ['hello'], into32),
          ).toString('hex'),
        ).toBe(expectedEmpty)

        const into64 = new Uint8Array(64)
        expect(
          Buffer.from(
            adapter.hmacSha256Into(emptyKey, ['hello'], into64),
          ).toString('hex'),
        ).toBe(expectedEmpty)
      }
    })

    test('provides monotonic clock, sleep, JSON file reading and serialization', async (): Promise<void> => {
      const before = adapter.nanoseconds()
      await adapter.sleep(15)
      const after = adapter.nanoseconds()
      expect(after).toBeGreaterThan(before)

      const directory = mkdtempSync(join(tmpdir(), 'netify-runtime-'))
      tempDirs.push(directory)
      const filePath = join(directory, 'peers.json')
      writeFileSync(filePath, JSON.stringify({ peers: ['a', 'b'], count: 2 }))
      expect(await adapter.readJsonFile(filePath)).toEqual({
        peers: ['a', 'b'],
        count: 2,
      })

      const original = {
        id: 42,
        name: 'realm',
        bytes: new Uint8Array([1, 2, 3, 4]),
        tags: ['alpha', 'beta'],
      }
      const encoded = adapter.serialize(original)
      expect(encoded).toBeInstanceOf(Uint8Array)
      expect(adapter.deserialize(encoded)).toEqual(original)
    })

    test('echoes bytes over TCP listen and connect including writeRange', async (): Promise<void> => {
      const listener = await adapter.listen<null>({
        /**
         * Loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Ephemeral port
         */
        port: 0,
        /**
         * Echo incoming bytes back to peer
         */
        socket: {
          /**
           * Echo handler
           */
          data: (socket: RuntimeSocket<null>, bytes: Uint8Array): void => {
            socket.write(bytes)
          },
        },
      })
      listeners.push(listener)
      expect(listener.port).toBeGreaterThan(0)

      const chunks: Uint8Array[] = []
      let total = 0
      const done = Promise.withResolvers<Uint8Array>()
      const expectedLength = 10

      const client = await adapter.connect<string>({
        /**
         * Loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Bound server port
         */
        port: listener.port,
        /**
         * Collect echoed bytes
         */
        socket: {
          /**
           * Configure socket on open
           */
          open: (socket: RuntimeSocket<string>): void => {
            socket.data = 'client'
            socket.setNoDelay(true)
            socket.setKeepAlive(true)
            socket.timeout(10)
          },
          /**
           * Accumulate echoed chunks
           */
          data: (_socket: RuntimeSocket<string>, bytes: Uint8Array): void => {
            chunks.push(bytes.slice())
            total += bytes.byteLength
            if (total >= expectedLength) {
              const combined = new Uint8Array(total)
              let offset = 0
              for (const part of chunks) {
                combined.set(part, offset)
                offset += part.byteLength
              }

              done.resolve(combined)
            }
          },
        },
      })

      const first = new TextEncoder().encode('hello')
      const padded = new TextEncoder().encode('--world--')
      expect(client.write(first)).toBe(5)
      expect(client.write(padded, 2, 5)).toBe(5)

      const echoed = await done.promise
      expect(new TextDecoder().decode(echoed)).toBe('helloworld')
      client.end()
    })

    test('exchanges datagrams over bound and connected UDP sockets', async (): Promise<void> => {
      const received = Promise.withResolvers<string>()
      const server = await adapter.udpSocket({
        /**
         * Loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Ephemeral port
         */
        port: 0,
        /**
         * Echo datagram back to sender
         */
        socket: {
          /**
           * Datagram callback
           */
          data: (
            socket: RuntimeUdpSocket,
            bytes: Uint8Array,
            port: number,
            address: string,
          ): void => {
            socket.send(bytes, port, address)
          },
        },
      })
      udpSockets.push(server)
      expect(server.port).toBeGreaterThan(0)
      expect(server.remoteAddress).toBeNull()

      const resized = server.resizeBuffer('receive', 65536)
      expect(resized).not.toBeNull()
      expect(resized?.applied ?? 0).toBeGreaterThan(0)

      const client = await adapter.udpSocket({
        /**
         * Loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Ephemeral port
         */
        port: 0,
        /**
         * Connected peer
         */
        connect: {
          /**
           * Server host
           */
          hostname: '127.0.0.1',
          /**
           * Server port
           */
          port: server.port,
        },
        /**
         * Collect echoed reply
         */
        socket: {
          /**
           * Reply callback
           */
          data: (_socket: RuntimeUdpSocket, bytes: Uint8Array): void => {
            received.resolve(new TextDecoder().decode(bytes))
          },
        },
      })
      udpSockets.push(client)
      expect(client.remoteAddress?.port).toBe(server.port)

      const payload = new TextEncoder().encode('ping-udp')
      expect(client.send(payload)).toBe(true)
      expect(await received.promise).toBe('ping-udp')

      const batchReceived = Promise.withResolvers<number>()
      let batchCount = 0
      const collector = await adapter.udpSocket({
        /**
         * Loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Ephemeral port
         */
        port: 0,
        /**
         * Count batch datagrams
         */
        socket: {
          /**
           * Incoming batch item
           */
          data: (): void => {
            batchCount += 1
            if (batchCount >= 2) batchReceived.resolve(batchCount)
          },
        },
      })
      udpSockets.push(collector)

      const sentMany = server.sendMany([
        new TextEncoder().encode('one'),
        collector.port,
        '127.0.0.1',
        new TextEncoder().encode('two'),
        collector.port,
        '127.0.0.1',
      ])
      expect(sentMany).toBe(2)
      expect(await batchReceived.promise).toBe(2)
    })

    test('serves WebSocket echo, HTTP rejections and pub-sub topics', async (): Promise<void> => {
      type ClientState = { readonly id: number }
      let nextClientId = 1
      let seenIp = ''
      const openedSockets: RuntimeWebSocket<ClientState>[] = []

      const server = await adapter.serveWebSocket<ClientState>({
        /**
         * Loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Ephemeral port
         */
        port: 0,
        /**
         * Upgrade /ws and reject other paths
         */
        fetch: (
          request: Request,
          owner: RuntimeWebSocketServer<ClientState>,
        ): Response | undefined => {
          const url = new URL(request.url)
          if (url.pathname !== '/ws') {
            return new Response('nope', { status: 404 })
          }

          seenIp = owner.requestIP(request)?.address ?? ''
          const upgraded = owner.upgrade(request, {
            /**
             * Client state
             */
            data: { id: nextClientId++ },
          })
          return upgraded ? undefined : new Response(null, { status: 400 })
        },
        /**
         * Echo frames and join room topic
         */
        websocket: {
          /**
           * Payload cap
           */
          maxPayloadLength: 64 * 1024,
          /**
           * Idle timeout
           */
          idleTimeout: 30,
          /**
           * Backpressure ceiling
           */
          backpressureLimit: 1024 * 1024,
          /**
           * Keep slow readers open in test
           */
          closeOnBackpressureLimit: false,
          /**
           * Deflate off
           */
          perMessageDeflate: false,
          /**
           * Pings on
           */
          sendPings: true,
          /**
           * Subscribe every socket to lobby
           */
          open: (socket: RuntimeWebSocket<ClientState>): void => {
            openedSockets.push(socket)
            expect(socket.isSubscribed('lobby')).toBe(false)
            socket.subscribe('lobby')
            expect(socket.isSubscribed('lobby')).toBe(true)
          },
          /**
           * Echo text and binary messages
           */
          message: (
            socket: RuntimeWebSocket<ClientState>,
            message: string | Uint8Array,
          ): void => {
            if (typeof message === 'string') {
              if (message.startsWith('pub:')) {
                socket.publish('lobby', message.slice(4))
                return
              }

              socket.sendText(`echo:${message}`)
              return
            }

            socket.sendBinary(message)
          },
          /**
           * Clean close handler
           */
          close: (): void => {
            return
          },
        },
      })
      wsServers.push(server)

      const rejected = await fetch(
        `http://127.0.0.1:${String(server.port)}/missing`,
      )
      expect(rejected.status).toBe(404)
      expect(await rejected.text()).toBe('nope')

      const wsUrl = `ws://127.0.0.1:${String(server.port)}/ws`
      const first = await openWebSocket(wsUrl)
      const second = await openWebSocket(wsUrl)
      expect(seenIp.length).toBeGreaterThan(0)
      expect(server.subscriberCount('lobby')).toBe(2)

      first.socket.send('hello')
      expect(await first.nextMessage()).toBe('echo:hello')

      const binary = new Uint8Array([9, 8, 7, 6])
      first.socket.send(binary)
      expect(await first.nextMessage()).toEqual(binary)

      first.socket.send('pub:from-first')
      expect(await second.nextMessage()).toBe('from-first')

      server.publish('lobby', 'broadcast')
      expect(await first.nextMessage()).toBe('broadcast')
      expect(await second.nextMessage()).toBe('broadcast')

      const firstSocket = openedSockets[0]
      expect(firstSocket?.isSubscribed('lobby')).toBe(true)
      firstSocket?.unsubscribe('lobby')
      expect(firstSocket?.isSubscribed('lobby')).toBe(false)
      expect(server.subscriberCount('lobby')).toBe(1)

      first.socket.close(1000, 'done')
      second.socket.close(1000, 'done')
    })
  })
}

describe('Node runtime edge cases', (): void => {
  test('reports base-relative monotonic nanoseconds on NodeRuntime', async (): Promise<void> => {
    const node = new NodeRuntime()
    const first = node.nanoseconds()
    expect(first).toBeGreaterThanOrEqual(0)
    expect(first).toBeLessThan(Number.MAX_SAFE_INTEGER)

    await node.sleep(10)
    const second = node.nanoseconds()
    expect(second).toBeGreaterThan(first)
  })

  test('handles NodeProcessAdapter spawn errors and disconnected sends safely', async (): Promise<void> => {
    const node = new NodeRuntime()
    const originalExecPath = process.execPath
    const exitCodes: (number | null)[] = []

    process.execPath = '/nonexistent-netify-runtime-binary'
    let childProcess: ReturnType<NodeRuntime['spawnProcess']>
    try {
      childProcess = node.spawnProcess({
        /**
         * Dummy script path
         */
        script: 'noop.js',
        /**
         * Record exit notification
         */
        onExit: (code: number | null): void => {
          exitCodes.push(code)
        },
      })
    } finally {
      process.execPath = originalExecPath
    }

    const exitCode = await childProcess.exited
    expect(exitCode).toBe(1)
    expect(exitCodes).toEqual([null])
    expect((): void => {
      childProcess.send({ ping: true })
    }).not.toThrow()
  })

  test('cleans up NodeUdpSocketAdapter on bind errors without crashing', async (): Promise<void> => {
    const node = new NodeRuntime()
    const first = await node.udpSocket({
      /**
       * Loopback interface
       */
      hostname: '127.0.0.1',
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Empty handler
       */
      socket: {},
    })
    udpSockets.push(first)

    let bindError: unknown = null
    try {
      const duplicate = await node.udpSocket({
        /**
         * Same loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Conflicting bound port
         */
        port: first.port,
        /**
         * Empty handler
         */
        socket: {},
      })
      udpSockets.push(duplicate)
    } catch (error) {
      bindError = error
    }

    expect(bindError).toBeInstanceOf(Error)
  })

  test('drops a connect that is called off', async (): Promise<void> => {
    const giveUp = new AbortController()
    const start = performance.now()
    const connecting = caught(
      Runtime.node().connect({
        hostname: '192.0.2.1',
        port: 65000,
        socket: {},
        signal: giveUp.signal,
      }),
    )
    setTimeout((): void => {
      giveUp.abort()
    }, 20)
    const error = await connecting

    expect(error).toBeInstanceOf(Error)
    expect(performance.now() - start).toBeLessThan(1000)
  })

  test('sends default SNI and separates TLS handshake and TCP connect errors', async (): Promise<void> => {
    const node = new NodeRuntime()
    const seenClientHello = Promise.withResolvers<Uint8Array>()
    const rawListener = await node.listen<null>({
      /**
       * Loopback interface
       */
      hostname: '127.0.0.1',
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Capture ClientHello and reply with plain text
       */
      socket: {
        /**
         * Reject TLS handshake with plain bytes
         */
        data: (socket: RuntimeSocket<null>, bytes: Uint8Array): void => {
          seenClientHello.resolve(bytes.slice())
          socket.write(new TextEncoder().encode('not-tls\r\n'))
          socket.end()
        },
      },
    })
    listeners.push(rawListener)

    let handshakeFailures = 0
    let tlsConnectErrors = 0
    let handshakeError: unknown = null
    try {
      await node.connect<null>({
        /**
         * Non-IP hostname for default SNI
         */
        hostname: 'localhost',
        /**
         * Plain TCP server port
         */
        port: rawListener.port,
        /**
         * Default TLS client settings
         */
        tls: {},
        /**
         * Track handshake and connect error callbacks
         */
        socket: {
          /**
           * Record TLS handshake failure
           */
          handshake: (_socket: RuntimeSocket<null>, success: boolean): void => {
            if (!success) handshakeFailures += 1
          },
          /**
           * Record TCP connect failure
           */
          connectError: (): void => {
            tlsConnectErrors += 1
          },
        },
      })
    } catch (error) {
      handshakeError = error
    }

    expect(handshakeError).toBeInstanceOf(Error)
    expect(handshakeFailures).toBe(1)
    expect(tlsConnectErrors).toBe(0)

    const clientHello = await seenClientHello.promise
    expect(Buffer.from(clientHello).includes(Buffer.from('localhost'))).toBe(
      true,
    )

    const closedListener = await node.listen<null>({
      /**
       * Loopback interface
       */
      hostname: '127.0.0.1',
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Empty handler
       */
      socket: {},
    })
    const unusedPort = closedListener.port
    void closedListener.stop(true)

    let refusedHandshakes = 0
    let refusedConnectErrors = 0
    let refusedError: unknown = null
    try {
      await node.connect<null>({
        /**
         * Loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Closed port
         */
        port: unusedPort,
        /**
         * Default TLS client settings
         */
        tls: {},
        /**
         * Track handshake and connect error callbacks
         */
        socket: {
          /**
           * Record handshake failure
           */
          handshake: (): void => {
            refusedHandshakes += 1
          },
          /**
           * Record TCP connect failure
           */
          connectError: (): void => {
            refusedConnectErrors += 1
          },
        },
      })
    } catch (error) {
      refusedError = error
    }

    expect(refusedError).toBeInstanceOf(Error)
    expect(refusedConnectErrors).toBe(1)
    expect(refusedHandshakes).toBe(0)
  })

  test('enforces Node TLS pre-handshake timeout and raw admission before handshake', async (): Promise<void> => {
    const certificate = await createCertificate()
    const admitCalls: string[] = []

    Runtime.use(Runtime.node())
    const server = await new ServerBootstrap()
      .options({
        /**
         * Self-signed TLS credentials
         */
        tls: certificate,
        /**
         * Drop stalled TLS handshakes quickly
         */
        handshakeTimeout: 120,
        /**
         * Single active connection slot
         */
        maxConnections: 1,
        /**
         * Track admission checks
         */
        admit: (address: string): boolean => {
          admitCalls.push(address)
          return true
        },
      })
      .childHandler((channel): void => {
        channel.pipeline.addLast<EchoHandler>('echo', new EchoHandler())
      })
      .bind({
        /**
         * Loopback interface
         */
        hostname: '127.0.0.1',
        /**
         * Ephemeral port
         */
        port: 0,
      })
    bootstrapServers.push(server)

    const port = 'port' in server.address ? server.address.port : 0
    expect(port).toBeGreaterThan(0)

    const stalled = net.createConnection({
      /**
       * Loopback interface
       */
      host: '127.0.0.1',
      /**
       * Server port
       */
      port,
    })
    rawSockets.push(stalled)
    const stalledConnected = Promise.withResolvers<undefined>()
    const stalledClosed = Promise.withResolvers<undefined>()
    stalled.once('connect', (): void => {
      stalledConnected.resolve(undefined)
    })
    stalled.once('close', (): void => {
      stalledClosed.resolve(undefined)
    })
    await stalledConnected.promise
    await Bun.sleep(15)

    const rejected = net.createConnection({
      /**
       * Loopback interface
       */
      host: '127.0.0.1',
      /**
       * Server port
       */
      port,
    })
    rawSockets.push(rejected)
    const rejectedClosed = Promise.withResolvers<number>()
    const rejectedAt = performance.now()
    rejected.once('close', (): void => {
      rejectedClosed.resolve(performance.now() - rejectedAt)
    })
    expect(await rejectedClosed.promise).toBeLessThan(100)

    await stalledClosed.promise
    await Bun.sleep(15)

    const node = Runtime.node()
    const echoed = Promise.withResolvers<string>()
    const tlsClient = await node.connect<null>({
      /**
       * Loopback interface
       */
      hostname: '127.0.0.1',
      /**
       * Server port
       */
      port,
      /**
       * Trust self-signed cert in test
       */
      tls: {
        /**
         * Skip CA verification for self-signed fixture
         */
        rejectUnauthorized: false,
      },
      /**
       * Collect echoed reply
       */
      socket: {
        /**
         * Decode echoed bytes
         */
        data: (_socket: RuntimeSocket<null>, bytes: Uint8Array): void => {
          echoed.resolve(new TextDecoder().decode(bytes))
        },
      },
    })

    const ownedPayload = new TextEncoder().encode('secure-ok')
    expect(tlsClient.writeOwned?.(ownedPayload)).toBe(ownedPayload.byteLength)
    expect(await echoed.promise).toBe('secure-ok')
    tlsClient.end()

    await Bun.sleep(25)
    expect(admitCalls.length).toBe(3)
  })

  test('sends owned and subview UDP payloads cleanly on NodeRuntime', async (): Promise<void> => {
    const node = new NodeRuntime()
    const received: string[] = []
    const done = Promise.withResolvers<undefined>()

    const receiver = await node.udpSocket({
      /**
       * Loopback interface
       */
      hostname: '127.0.0.1',
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Record incoming payloads
       */
      socket: {
        /**
         * Collect datagrams
         */
        data: (_socket: RuntimeUdpSocket, bytes: Uint8Array): void => {
          received.push(new TextDecoder().decode(bytes))
          if (received.length >= 2) done.resolve(undefined)
        },
      },
    })
    udpSockets.push(receiver)

    const sender = await node.udpSocket({
      /**
       * Loopback interface
       */
      hostname: '127.0.0.1',
      /**
       * Ephemeral port
       */
      port: 0,
      /**
       * Empty handler
       */
      socket: {},
    })
    udpSockets.push(sender)

    const owned = new TextEncoder().encode('owned-udp')
    const slab = new TextEncoder().encode('xxsubview-udpyy')
    const view = slab.subarray(2, 13)
    expect(sender.send(owned, receiver.port, '127.0.0.1')).toBe(true)
    expect(sender.send(view, receiver.port, '127.0.0.1')).toBe(true)
    slab.fill(0)

    await done.promise
    expect(received.sort()).toEqual(['owned-udp', 'subview-udp'])
  })
})
