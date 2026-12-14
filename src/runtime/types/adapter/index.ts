import type { RuntimeBytes } from '../bytes/index.ts'
import type { RuntimeProcess } from '../process/handle/index.ts'
import type { RuntimeThreadOptions } from '../process/options/index.ts'
import type { RuntimeSpawnOptions } from '../process/spawn/index.ts'
import type { RuntimeThread } from '../process/thread/index.ts'
import type { RuntimeWorkerChannel } from '../process/worker/index.ts'
import type { RuntimeConnectOptions } from '../socket/connect/index.ts'
import type { RuntimeSocket } from '../socket/handle/index.ts'
import type { RuntimeListenOptions } from '../socket/listen/index.ts'
import type { RuntimeListener } from '../socket/listener/index.ts'
import type { RuntimeUdpOptions } from '../udp/options/index.ts'
import type { RuntimeUdpSocket } from '../udp/socket/index.ts'
import type { RuntimeServeWebSocketOptions } from '../websocket/options/index.ts'
import type { RuntimeWebSocketServer } from '../websocket/server/index.ts'
import type { RuntimeXmlDocument } from '../xml/document/index.ts'

/**
 * Pluggable platform adapter
 */
export type RuntimeAdapter = {
  /**
   * Short identifier for this runtime
   */
  readonly name: string

  /**
   * Starts a TCP or Unix stream listener
   * @param options bind address, TLS and socket callbacks
   */
  listen<T = unknown>(
    options: RuntimeListenOptions<T>,
  ): Promise<RuntimeListener>

  /**
   * Opens a TCP or Unix stream connection
   * @param options peer address, TLS and socket callbacks
   */
  connect<T = unknown>(
    options: RuntimeConnectOptions<T>,
  ): Promise<RuntimeSocket<T>>

  /**
   * Opens a bound or connected UDP socket
   * @param options bind address, optional peer and callbacks
   */
  udpSocket(options: RuntimeUdpOptions): Promise<RuntimeUdpSocket>

  /**
   * Starts a WebSocket-capable HTTP server
   * @param options bind settings, fetch gate and callbacks
   */
  serveWebSocket<T = unknown>(
    options: RuntimeServeWebSocketOptions<T>,
  ): Promise<RuntimeWebSocketServer<T>>

  /**
   * Byte slice, write, copy and base64 helpers
   */
  readonly bytes: RuntimeBytes

  /**
   * Compresses bytes synchronously with Zstandard
   * @param input raw bytes
   * @param level optional Zstandard compression level
   */
  zstdCompressSync(input: Uint8Array, level?: number): Uint8Array

  /**
   * Compresses bytes synchronously with gzip
   * @param input raw bytes
   * @param level optional gzip compression level
   */
  gzipCompressSync(input: Uint8Array, level?: number): Uint8Array

  /**
   * Computes a base64-encoded SHA-1 digest
   * @param input string or bytes to hash
   */
  sha1Base64(input: string | Uint8Array): string

  /**
   * Computes a hex-encoded SHA-1 digest
   * @param input string or bytes to hash
   */
  sha1Hex(input: string | Uint8Array): string

  /**
   * Computes an HMAC-SHA256 digest
   * @param secret signing key
   * @param chunks ordered message parts
   */
  hmacSha256(
    secret: string | Uint8Array,
    chunks: readonly (string | Uint8Array)[],
  ): Uint8Array

  /**
   * Writes an HMAC-SHA256 digest into target
   * @param secret signing key
   * @param chunks ordered message parts
   * @param target destination buffer
   */
  hmacSha256Into(
    secret: string | Uint8Array,
    chunks: readonly (string | Uint8Array)[],
    target: Uint8Array,
  ): Uint8Array

  /**
   * Unsigned 32-bit xxHash32 of a UTF-8 string
   * @param input string to hash
   */
  xxHash32(input: string): number

  /**
   * Monotonic clock in nanoseconds
   */
  nanoseconds(): number

  /**
   * Resolves after the requested delay
   * @param milliseconds time to wait
   */
  sleep(milliseconds: number): Promise<void>

  /**
   * Reads and parses a UTF-8 JSON file from disk
   * @param path file path
   */
  readJsonFile(path: string): Promise<unknown>

  /**
   * Serializes a JavaScript value
   * @param value value to encode
   */
  serialize(value: unknown): Uint8Array

  /**
   * Deserializes bytes produced by serialize
   * @param bytes encoded payload
   */
  deserialize(bytes: Uint8Array): unknown

  /**
   * Parses XML into a plain object tree
   * @param text raw XML string
   */
  parseXml(text: string): RuntimeXmlDocument

  /**
   * Spawns a child process with IPC
   * @param options script, args, env and callbacks
   */
  spawnProcess(options: RuntimeSpawnOptions): RuntimeProcess

  /**
   * Spawns a worker thread
   * @param options script, args and env
   */
  spawnThread(options: RuntimeThreadOptions): RuntimeThread

  /**
   * Parent message channel inside a worker, or null
   */
  workerChannel(): RuntimeWorkerChannel | null
}
