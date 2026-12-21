import type { NativeBunListener } from '../listener/index.ts'
import type { NativeBunServer } from '../server/index.ts'
import type { NativeBunSocket } from '../socket/index.ts'
import type { NativeBunSubprocess } from '../subprocess/index.ts'
import type { NativeBunUdpSocket } from '../udp/index.ts'

/**
 * Structural shape of Bun.CryptoHasher
 */
export type NativeBunCryptoHasher = {
  /**
   * Feeds bytes or text into the hash
   * @param input string or bytes to hash
   */
  update(input: string | Uint8Array): NativeBunCryptoHasher

  /**
   * Produces a digest in the chosen encoding or target buffer
   * @param encoding output encoding or destination buffer
   */
  digest(encoding?: 'base64' | 'hex' | Uint8Array): string | Uint8Array
}

/**
 * Structural shape of the global Bun namespace
 */
export type BunGlobal = {
  /**
   * Whether running on the main thread
   */
  readonly isMainThread: boolean

  /**
   * Opens a TCP or Unix listener
   * @param options listener configuration
   */
  listen(options: Record<string, unknown>): NativeBunListener

  /**
   * Opens a TCP or Unix client socket
   * @param options dial configuration
   */
  connect<T>(options: Record<string, unknown>): Promise<NativeBunSocket<T>>

  /**
   * Opens a UDP socket
   * @param options datagram configuration
   */
  udpSocket(options: Record<string, unknown>): Promise<NativeBunUdpSocket>

  /**
   * Starts an HTTP and WebSocket server
   * @param options server configuration
   */
  serve<T>(options: Record<string, unknown>): NativeBunServer<T>

  /**
   * Compresses bytes with Zstandard
   * @param input raw bytes
   * @param options optional compression level
   */
  zstdCompressSync(
    input: Uint8Array,
    options?: {
      /**
       * Compression level
       */
      readonly level?: number
    },
  ): Uint8Array

  /**
   * Compresses bytes with gzip
   * @param input raw bytes
   * @param options optional compression level
   */
  gzipSync(
    input: Uint8Array,
    options?: {
      /**
       * Compression level
       */
      readonly level?: number
    },
  ): Uint8Array

  /**
   * Constructor for Bun.CryptoHasher
   */
  readonly CryptoHasher: new (
    algorithm: string,
    key?: string | Uint8Array,
  ) => NativeBunCryptoHasher

  /**
   * Fast non-cryptographic hash functions
   */
  readonly hash: {
    /**
     * Unsigned 32-bit xxHash32
     * @param input string to hash
     */
    xxHash32(input: string): number
  }

  /**
   * Monotonic clock in nanoseconds
   */
  nanoseconds(): number

  /**
   * Resolves after a delay in milliseconds
   * @param milliseconds delay duration
   */
  sleep(milliseconds: number): Promise<void>

  /**
   * Opens a lazy file handle
   * @param path file path
   */
  file(path: string): {
    /**
     * Parses the file as JSON
     */
    json(): Promise<unknown>
  }

  /**
   * Spawns a child process
   * @param options spawn configuration
   */
  spawn(options: Record<string, unknown>): NativeBunSubprocess
}
