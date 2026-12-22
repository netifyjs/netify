import { once } from 'node:events'
import { type NetConnectOpts, connect } from 'node:net'
import { setTimeout as sleep } from 'node:timers/promises'
import {
  gunzipSync,
  gzipSync,
  zstdCompressSync,
  zstdDecompressSync,
} from 'node:zlib'

import { TestChild } from '../child/index.ts'
import { TestDatagram, type TestDatagramOptions } from '../datagram/index.ts'
import { type TestListenOptions, TestListener } from '../listener/index.ts'
import { TestSocket } from '../socket/index.ts'

/**
 * The parts of Bun the tests use, on Node
 * @class
 */
export class TestPlatform {
  /**
   * Environment variables
   */
  public readonly env: NodeJS.ProcessEnv

  /**
   * Compresses with gzip
   */
  public readonly gzipSync: typeof gzipSync

  /**
   * Unpacks gzip
   */
  public readonly gunzipSync: typeof gunzipSync

  /**
   * Compresses with Zstandard
   */
  public readonly zstdCompressSync: typeof zstdCompressSync

  /**
   * Unpacks Zstandard
   */
  public readonly zstdDecompressSync: typeof zstdDecompressSync

  /**
   * Picks up what Node has already
   */
  public constructor() {
    this.env = process.env
    this.gzipSync = gzipSync
    this.gunzipSync = gunzipSync
    this.zstdCompressSync = zstdCompressSync
    this.zstdDecompressSync = zstdDecompressSync
  }

  /**
   * Waits a while
   * @param milliseconds how long
   */
  public async sleep(milliseconds: number): Promise<void> {
    await sleep(milliseconds)
  }

  /**
   * Collects garbage
   */
  public gc(): void {
    globalThis.gc?.()
  }

  /**
   * Dials a server
   * @param options where to and who hears about it
   */
  public async connect(options: TestListenOptions): Promise<TestSocket> {
    const target: NetConnectOpts =
      options.unix === undefined
        ? { host: options.hostname ?? '127.0.0.1', port: options.port ?? 0 }
        : { path: options.unix }
    const raw = connect(target)
    await once(raw, 'connect')

    const socket = new TestSocket(raw, options.socket)
    options.socket.open?.(socket)
    return socket
  }

  /**
   * Starts a server
   * @param options where to listen and who hears about it
   */
  public listen(options: TestListenOptions): TestListener {
    return new TestListener(options)
  }

  /**
   * Binds a UDP socket
   * @param options where to bind and who hears about it
   */
  public udpSocket(options: TestDatagramOptions): Promise<TestDatagram> {
    return TestDatagram.open(options)
  }

  /**
   * Runs a script in its own process
   * @param options the command
   */
  public spawn(
    options: readonly string[] | { readonly cmd: readonly string[] },
  ): TestChild {
    const command = 'cmd' in options ? options.cmd : options
    return new TestChild(command.slice(1))
  }
}
