import { createHash, createHmac } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import * as v8 from 'node:v8'
import * as zlib from 'node:zlib'

import { RuntimeBytesHelper } from '../../bytes/index.ts'
import type {
  RuntimeAdapter,
  RuntimeBytes,
  RuntimeConnectOptions,
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeProcess,
  RuntimeServeWebSocketOptions,
  RuntimeSocket,
  RuntimeSpawnOptions,
  RuntimeThread,
  RuntimeThreadOptions,
  RuntimeUdpOptions,
  RuntimeUdpSocket,
  RuntimeWebSocketServer,
  RuntimeWorkerChannel,
  RuntimeXmlDocument,
} from '../../types/index.ts'
import { NodeWorkerChannel } from '../process/channel/index.ts'
import { NodeProcessAdapter } from '../process/child/index.ts'
import { NodeThreadAdapter } from '../process/thread/index.ts'
import { NodeStreamTransport } from '../socket/transport/index.ts'
import { NodeUdpSocketAdapter } from '../udp/socket/index.ts'
import { NodeWebSocketServer } from '../websocket/server/index.ts'
import { NodeXmlParser } from '../xml/parser/index.ts'
import type { ZlibWithZstd } from '../zstd/bindings/index.ts'
import type { ZstdCompressSync } from '../zstd/compress/index.ts'

/**
 * Node runtime backed by built-in modules
 * @class
 */
export class NodeRuntime implements RuntimeAdapter {
  /**
   * Starting monotonic timestamp in nanoseconds
   */
  private static readonly baseNanoseconds: bigint = process.hrtime.bigint()

  /**
   * Native Zstandard compressor from node:zlib, or null
   */
  private static readonly nativeZstdCompress: ZstdCompressSync | null =
    typeof (zlib as unknown as ZlibWithZstd).zstdCompressSync === 'function'
      ? ((zlib as unknown as ZlibWithZstd).zstdCompressSync ?? null)
      : null

  /**
   * Zstandard compression level parameter constant, or null
   */
  private static readonly zstdLevelParameter: number | null =
    (zlib as unknown as ZlibWithZstd).constants.ZSTD_c_compressionLevel ?? null

  /**
   * Runtime identifier
   */
  public readonly name: string

  /**
   * Byte helpers
   */
  public readonly bytes: RuntimeBytes

  /**
   * TCP, Unix and TLS stream helper
   */
  private readonly stream: NodeStreamTransport

  /**
   * XML parser helper
   */
  private readonly xml: NodeXmlParser

  /**
   * Sets up a Node runtime adapter
   */
  public constructor() {
    this.name = 'node'
    this.bytes = RuntimeBytesHelper.shared
    this.stream = new NodeStreamTransport()
    this.xml = new NodeXmlParser()
  }

  /**
   * Starts a TCP, Unix or TLS listener
   * @param options bind address, TLS and callbacks
   */
  public listen<T = unknown>(
    options: RuntimeListenOptions<T>,
  ): Promise<RuntimeListener> {
    return this.stream.listen<T>(options)
  }

  /**
   * Connects to a TCP, Unix or TLS peer
   * @param options peer address, TLS and callbacks
   */
  public connect<T = unknown>(
    options: RuntimeConnectOptions<T>,
  ): Promise<RuntimeSocket<T>> {
    return this.stream.connect<T>(options)
  }

  /**
   * Opens a bound or connected UDP socket via node:dgram
   * @param options bind address, optional peer and callbacks
   */
  public udpSocket(options: RuntimeUdpOptions): Promise<RuntimeUdpSocket> {
    return NodeUdpSocketAdapter.open(options)
  }

  /**
   * Starts a WebSocket-capable HTTP server
   * @param options bind settings, fetch gate and callbacks
   */
  public serveWebSocket<T = unknown>(
    options: RuntimeServeWebSocketOptions<T>,
  ): Promise<RuntimeWebSocketServer<T>> {
    return NodeWebSocketServer.start<T>(options)
  }

  /**
   * Compresses bytes with Zstandard
   * @param input raw bytes
   * @param level optional compression level
   */
  public zstdCompressSync(input: Uint8Array, level?: number): Uint8Array {
    const compress = NodeRuntime.nativeZstdCompress
    if (compress === null) {
      throw new Error('Zstandard compression requires Node 22.15 or newer')
    }

    const levelKey = NodeRuntime.zstdLevelParameter
    const compressed =
      level === undefined || levelKey === null
        ? compress(input)
        : compress(input, {
            /**
             * Zstandard compression parameters
             */
            params: { [levelKey]: level },
          })
    return new Uint8Array(
      compressed.buffer,
      compressed.byteOffset,
      compressed.byteLength,
    )
  }

  /**
   * Compresses bytes synchronously with gzip via node:zlib
   * @param input raw bytes
   * @param level optional gzip compression level
   */
  public gzipCompressSync(input: Uint8Array, level?: number): Uint8Array {
    const compressed =
      level === undefined
        ? zlib.gzipSync(input)
        : zlib.gzipSync(input, {
            /**
             * Requested gzip level
             */
            level,
          })
    return new Uint8Array(
      compressed.buffer,
      compressed.byteOffset,
      compressed.byteLength,
    )
  }

  /**
   * Computes a base64 SHA-1 digest via node:crypto
   * @param input string or bytes to hash
   */
  public sha1Base64(input: string | Uint8Array): string {
    return createHash('sha1').update(input).digest('base64')
  }

  /**
   * Computes a hex SHA-1 digest via node:crypto
   * @param input string or bytes to hash
   */
  public sha1Hex(input: string | Uint8Array): string {
    return createHash('sha1').update(input).digest('hex')
  }

  /**
   * Computes an HMAC-SHA256 digest
   * @param secret signing key
   * @param chunks ordered message parts
   */
  public hmacSha256(
    secret: string | Uint8Array,
    chunks: readonly (string | Uint8Array)[],
  ): Uint8Array {
    const hmac = createHmac('sha256', secret)
    for (const chunk of chunks) {
      hmac.update(chunk)
    }

    const digest = hmac.digest()
    return new Uint8Array(digest.buffer, digest.byteOffset, digest.byteLength)
  }

  /**
   * Computes an HMAC-SHA256 digest directly into target
   * @param secret signing key
   * @param chunks ordered message parts
   * @param target destination buffer of at least 32 bytes
   */
  public hmacSha256Into(
    secret: string | Uint8Array,
    chunks: readonly (string | Uint8Array)[],
    target: Uint8Array,
  ): Uint8Array {
    const hmac = createHmac('sha256', secret)
    for (const chunk of chunks) {
      hmac.update(chunk)
    }

    const digest = hmac.digest()
    target.set(digest, 0)
    return target.byteLength === 32 ? target : target.subarray(0, 32)
  }

  /**
   * Computes unsigned 32-bit xxHash32 in pure TypeScript
   * @param input string to hash
   */
  public xxHash32(input: string): number {
    return RuntimeBytesHelper.xxHash32(input)
  }

  /**
   * Monotonic clock in nanoseconds via process.hrtime.bigint
   */
  public nanoseconds(): number {
    return Number(process.hrtime.bigint() - NodeRuntime.baseNanoseconds)
  }

  /**
   * Resolves after the requested delay in milliseconds
   * @param milliseconds delay duration
   */
  public sleep(milliseconds: number): Promise<void> {
    return new Promise<void>((resolve: () => void): void => {
      setTimeout(resolve, milliseconds)
    })
  }

  /**
   * Reads and parses a UTF-8 JSON file via node:fs/promises
   * @param path file path
   */
  public async readJsonFile(path: string): Promise<unknown> {
    const content = await readFile(path, 'utf8')
    return JSON.parse(content) as unknown
  }

  /**
   * Serialises a JavaScript value via node:v8
   * @param value value to serialise
   */
  public serialize(value: unknown): Uint8Array {
    const encoded = v8.serialize(value)
    return new Uint8Array(
      encoded.buffer,
      encoded.byteOffset,
      encoded.byteLength,
    )
  }

  /**
   * Deserialises bytes via node:v8
   * @param bytes serialised payload
   */
  public deserialize(bytes: Uint8Array): unknown {
    return v8.deserialize(bytes)
  }

  /**
   * Parses XML with @eksml/xml
   * @param text raw XML string
   */
  public parseXml(text: string): RuntimeXmlDocument {
    return this.xml.parse(text)
  }

  /**
   * Spawns a child process with IPC
   * @param options script, args, env and callbacks
   */
  public spawnProcess(options: RuntimeSpawnOptions): RuntimeProcess {
    return new NodeProcessAdapter(options)
  }

  /**
   * Spawns a worker thread
   * @param options script, args and env
   */
  public spawnThread(options: RuntimeThreadOptions): RuntimeThread {
    return new NodeThreadAdapter(options)
  }

  /**
   * Parent channel inside a Node worker, or null
   */
  public workerChannel(): RuntimeWorkerChannel | null {
    return NodeWorkerChannel.current()
  }
}
