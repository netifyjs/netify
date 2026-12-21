import { createRequire } from 'node:module'

import { RuntimeBytesHelper } from '../../bytes/index.ts'
import type { RuntimeAdapter } from '../../types/adapter/index.ts'
import type { RuntimeBytes } from '../../types/bytes/index.ts'
import type { RuntimeProcess } from '../../types/process/handle/index.ts'
import type { RuntimeThreadOptions } from '../../types/process/options/index.ts'
import type { RuntimeSpawnOptions } from '../../types/process/spawn/index.ts'
import type { RuntimeThread } from '../../types/process/thread/index.ts'
import type { RuntimeWorkerChannel } from '../../types/process/worker/index.ts'
import type { RuntimeConnectOptions } from '../../types/socket/connect/index.ts'
import type { RuntimeSocket } from '../../types/socket/handle/index.ts'
import type { RuntimeListenOptions } from '../../types/socket/listen/index.ts'
import type { RuntimeListener } from '../../types/socket/listener/index.ts'
import type { RuntimeUdpOptions } from '../../types/udp/options/index.ts'
import type { RuntimeUdpSocket } from '../../types/udp/socket/index.ts'
import type { RuntimeServeWebSocketOptions } from '../../types/websocket/options/index.ts'
import type { RuntimeWebSocketServer } from '../../types/websocket/server/index.ts'
import type { RuntimeXmlDocument } from '../../types/xml/document/index.ts'
import { XmlSafety } from '../../xml/index.ts'
import type { BunGlobal } from '../native/global/index.ts'
import { BunProcessAdapter } from '../process/index.ts'
import { BunSocketBridge } from '../socket/index.ts'
import { BunThreadAdapter } from '../thread/index.ts'
import { BunUdpSocketAdapter } from '../udp/index.ts'
import { BunWebSocketServerAdapter } from '../websocket/index.ts'
import { BunWorkerChannel } from '../worker/index.ts'

/**
 * Shape of the lazily loaded bun:jsc module
 */
export type BunJscModule = {
  /**
   * Serializes a JavaScript value
   */
  readonly serialize: (value: unknown) => ArrayBuffer | SharedArrayBuffer

  /**
   * Deserializes a previously serialized payload
   */
  readonly deserialize: (bytes: Uint8Array) => unknown
}

/**
 * Shape of the lazily loaded bun XML helper
 */
export type BunModule = {
  /**
   * Native XML parser namespace
   */
  readonly XML: {
    /**
     * Parses XML text into an object tree
     * @param text raw XML string
     */
    parse(text: string): RuntimeXmlDocument
  }
}

/**
 * RuntimeAdapter backed directly by Bun native APIs
 * @class
 */
export class BunRuntime implements RuntimeAdapter {
  /**
   * Zero-padded RFC 2104 block for empty HMAC keys
   */
  private static readonly emptyHmacKey: Uint8Array = new Uint8Array(64)

  /**
   * Runtime identifier
   */
  public readonly name: string

  /**
   * Byte manipulation helpers
   */
  public readonly bytes: RuntimeBytes

  /**
   * Cached native Bun namespace
   */
  private readonly bun: BunGlobal

  /**
   * TCP and Unix stream helper
   */
  private readonly sockets: BunSocketBridge

  /**
   * Cached bun:jsc module, or null
   */
  private jscModule: BunJscModule | null

  /**
   * Cached bun XML module, or null
   */
  private bunModule: BunModule | null

  /**
   * Scratch buffer for short digest targets
   */
  private readonly digestScratch: Uint8Array

  /**
   * Leading 32-byte view of the digest scratch buffer
   */
  private readonly digestScratch32: Uint8Array

  /**
   * Binds native Bun APIs
   */
  public constructor() {
    this.name = 'bun'
    this.bytes = RuntimeBytesHelper.shared
    this.bun = BunRuntime.native()
    this.sockets = new BunSocketBridge(this.bun)
    this.jscModule = null
    this.bunModule = null
    this.digestScratch = new Uint8Array(64)
    this.digestScratch32 = this.digestScratch.subarray(0, 32)
  }

  /**
   * Starts a TCP or Unix stream listener via Bun.listen
   * @param options bind address, TLS and socket callbacks
   */
  public listen<T = unknown>(
    options: RuntimeListenOptions<T>,
  ): Promise<RuntimeListener> {
    return this.sockets.listen<T>(options)
  }

  /**
   * Connects to a TCP or Unix stream endpoint via Bun.connect
   * @param options target address, TLS and socket callbacks
   */
  public connect<T = unknown>(
    options: RuntimeConnectOptions<T>,
  ): Promise<RuntimeSocket<T>> {
    return this.sockets.connect<T>(options)
  }

  /**
   * Opens a bound or connected UDP socket via Bun.udpSocket
   * @param options bind settings, optional peer and callbacks
   */
  public udpSocket(options: RuntimeUdpOptions): Promise<RuntimeUdpSocket> {
    return BunUdpSocketAdapter.open(this.bun, options)
  }

  /**
   * Starts a native WebSocket server via Bun.serve
   * @param options bind address, fetch gate and WebSocket callbacks
   */
  public serveWebSocket<T = unknown>(
    options: RuntimeServeWebSocketOptions<T>,
  ): Promise<RuntimeWebSocketServer<T>> {
    return BunWebSocketServerAdapter.serve<T>(this.bun, options)
  }

  /**
   * Compresses bytes synchronously with Zstandard
   * @param input raw bytes
   * @param level optional compression level
   */
  public zstdCompressSync(input: Uint8Array, level?: number): Uint8Array {
    if (level === undefined) return this.bun.zstdCompressSync(input)

    return this.bun.zstdCompressSync(input, {
      /**
       * Requested Zstandard level
       */
      level,
    })
  }

  /**
   * Compresses bytes synchronously with gzip
   * @param input raw bytes
   * @param level optional compression level
   */
  public gzipCompressSync(input: Uint8Array, level?: number): Uint8Array {
    if (level === undefined) return this.bun.gzipSync(input)

    return this.bun.gzipSync(input, {
      /**
       * Requested gzip level
       */
      level,
    })
  }

  /**
   * Computes a base64 SHA-1 digest
   * @param input string or bytes to hash
   */
  public sha1Base64(input: string | Uint8Array): string {
    return new this.bun.CryptoHasher('sha1')
      .update(input)
      .digest('base64') as string
  }

  /**
   * Computes a hex SHA-1 digest
   * @param input string or bytes to hash
   */
  public sha1Hex(input: string | Uint8Array): string {
    return new this.bun.CryptoHasher('sha1')
      .update(input)
      .digest('hex') as string
  }

  /**
   * Computes an HMAC-SHA256 digest across chunks
   * @param secret signing key
   * @param chunks ordered message parts
   */
  public hmacSha256(
    secret: string | Uint8Array,
    chunks: readonly (string | Uint8Array)[],
  ): Uint8Array {
    const key = secret.length === 0 ? BunRuntime.emptyHmacKey : secret
    const hasher = new this.bun.CryptoHasher('sha256', key)
    for (const chunk of chunks) {
      hasher.update(chunk)
    }

    return hasher.digest() as Uint8Array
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
    const key = secret.length === 0 ? BunRuntime.emptyHmacKey : secret
    const hasher = new this.bun.CryptoHasher('sha256', key)
    for (const chunk of chunks) {
      hasher.update(chunk)
    }

    if (target.byteLength >= 64) {
      hasher.digest(target)
      return target.subarray(0, 32)
    }

    hasher.digest(this.digestScratch)
    target.set(this.digestScratch32, 0)
    return target.byteLength === 32 ? target : target.subarray(0, 32)
  }

  /**
   * Computes unsigned 32-bit xxHash32 via Bun.hash.xxHash32
   * @param input string to hash
   */
  public xxHash32(input: string): number {
    return this.bun.hash.xxHash32(input)
  }

  /**
   * Monotonic clock in nanoseconds via Bun.nanoseconds
   */
  public nanoseconds(): number {
    return this.bun.nanoseconds()
  }

  /**
   * Sleeps for the requested milliseconds via Bun.sleep
   * @param milliseconds delay duration
   */
  public sleep(milliseconds: number): Promise<void> {
    return this.bun.sleep(milliseconds)
  }

  /**
   * Reads and parses a JSON file via Bun.file
   * @param path file path
   */
  public readJsonFile(path: string): Promise<unknown> {
    return this.bun.file(path).json()
  }

  /**
   * Serialises a JavaScript value via bun:jsc
   * @param value value to serialise
   */
  public serialize(value: unknown): Uint8Array {
    const encoded = this.loadJsc().serialize(value)
    return new Uint8Array(encoded)
  }

  /**
   * Deserialises bytes via bun:jsc
   * @param bytes serialised payload
   */
  public deserialize(bytes: Uint8Array): unknown {
    return this.loadJsc().deserialize(bytes)
  }

  /**
   * Parses XML via Bun's native XML parser
   * @param text raw XML string
   */
  public parseXml(text: string): RuntimeXmlDocument {
    XmlSafety.shared.scan(text)

    const parsed = this.loadBunModule().XML.parse(text)
    return XmlSafety.shared.sanitise(parsed)
  }

  /**
   * Spawns a child process with IPC via Bun.spawn
   * @param options script, arguments, environment and callbacks
   */
  public spawnProcess(options: RuntimeSpawnOptions): RuntimeProcess {
    return BunProcessAdapter.spawn(this.bun, options)
  }

  /**
   * Spawns a Bun Worker thread
   * @param options script, arguments and environment
   */
  public spawnThread(options: RuntimeThreadOptions): RuntimeThread {
    return BunThreadAdapter.spawn(options)
  }

  /**
   * Parent channel inside a Bun worker, or null
   */
  public workerChannel(): RuntimeWorkerChannel | null {
    return BunWorkerChannel.current(this.bun)
  }

  /**
   * Lazily requires bun:jsc on Bun
   */
  private loadJsc(): BunJscModule {
    if (this.jscModule !== null) return this.jscModule

    const requireFromModule = createRequire(import.meta.url)
    const specifier = ['bun', 'jsc'].join(':')
    this.jscModule = requireFromModule(specifier) as BunJscModule
    return this.jscModule
  }

  /**
   * Lazily requires the bun module on Bun
   */
  private loadBunModule(): BunModule {
    if (this.bunModule !== null) return this.bunModule

    const requireFromModule = createRequire(import.meta.url)
    const specifier = ['b', 'u', 'n'].join('')
    this.bunModule = requireFromModule(specifier) as BunModule
    return this.bunModule
  }

  /**
   * Global Bun namespace
   */
  private static native(): BunGlobal {
    const bun = (globalThis as unknown as { readonly Bun?: BunGlobal }).Bun
    if (bun === undefined) {
      throw new Error('Bun runtime is unavailable')
    }

    return bun
  }
}
