import type { RuntimeConnectOptions } from '../../types/socket/connect/index.ts'
import type { RuntimeSocket } from '../../types/socket/handle/index.ts'
import type { RuntimeSocketHandler } from '../../types/socket/handler/index.ts'
import type { RuntimeListenOptions } from '../../types/socket/listen/index.ts'
import type { RuntimeListener } from '../../types/socket/listener/index.ts'
import type { RuntimeTlsOptions } from '../../types/tls/options/index.ts'
import type { BunGlobal } from '../native/global/index.ts'
import type { NativeBunListener } from '../native/listener/index.ts'
import type { NativeBunSocket } from '../native/socket/index.ts'

/**
 * Structural shape of a native Bun socket handler
 */
export type NativeBunSocketHandler<T> = {
  /**
   * Requested binary payload type
   */
  readonly binaryType: 'uint8array'

  /**
   * Connection opened callback
   */
  readonly open?: (socket: NativeBunSocket<T>) => void

  /**
   * Incoming chunk callback
   */
  readonly data?: (socket: NativeBunSocket<T>, bytes: Uint8Array) => void

  /**
   * Backpressure drained callback
   */
  readonly drain?: (socket: NativeBunSocket<T>) => void

  /**
   * Transport error callback
   */
  readonly error?: (socket: NativeBunSocket<T>, error: Error) => void

  /**
   * Connection failure callback
   */
  readonly connectError?: (socket: NativeBunSocket<T>, error: Error) => void

  /**
   * Idle timeout callback
   */
  readonly timeout?: (socket: NativeBunSocket<T>) => void

  /**
   * Socket closed callback
   */
  readonly close?: (socket: NativeBunSocket<T>, error?: Error) => void

  /**
   * TLS handshake result callback
   */
  readonly handshake?: (
    socket: NativeBunSocket<T>,
    success: boolean,
    authorizationError: Error | null,
  ) => void
}

/**
 * Opens TCP and Unix stream sockets via Bun native APIs
 * @class
 */
export class BunSocketBridge {
  /**
   * Cached native Bun namespace
   */
  private readonly bun: BunGlobal

  /**
   * @param bun native Bun namespace
   */
  public constructor(bun: BunGlobal) {
    this.bun = bun
  }

  /**
   * Starts a TCP or Unix stream listener via Bun.listen
   * @param options bind address, TLS and socket callbacks
   */
  public listen<T>(options: RuntimeListenOptions<T>): Promise<RuntimeListener> {
    const socket = BunSocketBridge.socketHandler<T>(options.socket)
    const tls: RuntimeTlsOptions | undefined = options.tls

    let raw: NativeBunListener
    if ('unix' in options) {
      raw = this.bun.listen({
        /**
         * Unix socket path
         */
        unix: options.unix,
        /**
         * Socket lifecycle callbacks
         */
        socket,
        ...(tls === undefined ? {} : { tls }),
      })
      return Promise.resolve<RuntimeListener>({
        hostname: raw.hostname ?? options.unix,
        port: raw.port ?? 0,
        stop: (closeActiveConnections?: boolean): void => {
          raw.stop(closeActiveConnections)
        },
      })
    }

    const hostname = options.hostname ?? '0.0.0.0'
    raw = this.bun.listen({
      /**
       * Bound interface
       */
      hostname,
      /**
       * Bound port
       */
      port: options.port,
      /**
       * Shared port flag
       */
      reusePort: options.reusePort ?? false,
      /**
       * Socket lifecycle callbacks
       */
      socket,
      ...(tls === undefined ? {} : { tls }),
    })
    return Promise.resolve<RuntimeListener>({
      hostname: raw.hostname ?? hostname,
      port: raw.port ?? options.port,
      stop: (closeActiveConnections?: boolean): void => {
        raw.stop(closeActiveConnections)
      },
    })
  }

  /**
   * Connects to a TCP or Unix stream endpoint via Bun.connect
   * @param options target address, TLS and socket callbacks
   */
  public async connect<T>(
    options: RuntimeConnectOptions<T>,
  ): Promise<RuntimeSocket<T>> {
    const socket = BunSocketBridge.socketHandler<T>(options.socket)
    const tls: RuntimeTlsOptions | undefined = options.tls

    if ('unix' in options) {
      return await this.bun.connect<T>({
        /**
         * Unix socket path
         */
        unix: options.unix,
        /**
         * Socket lifecycle callbacks
         */
        socket,
        ...(tls === undefined ? {} : { tls }),
      })
    }

    return await this.bun.connect<T>({
      /**
       * Target host
       */
      hostname: options.hostname,
      /**
       * Target port
       */
      port: options.port,
      /**
       * Socket lifecycle callbacks
       */
      socket,
      ...(tls === undefined ? {} : { tls }),
    })
  }

  /**
   * Builds a Bun socket handler passing native sockets straight through
   * @param handler caller callbacks
   */
  private static socketHandler<T>(
    handler: RuntimeSocketHandler<T>,
  ): NativeBunSocketHandler<T> {
    return {
      /**
       * Plain Uint8Array chunks
       */
      binaryType: 'uint8array',
      ...(handler.open === undefined ? {} : { open: handler.open }),
      ...(handler.data !== undefined
        ? { data: handler.data }
        : handler.drain === undefined
          ? {
              /**
               * No-op data callback
               */
              data: (): void => {
                return
              },
            }
          : {}),
      ...(handler.drain === undefined ? {} : { drain: handler.drain }),
      ...(handler.error === undefined ? {} : { error: handler.error }),
      ...(handler.connectError === undefined
        ? {}
        : { connectError: handler.connectError }),
      ...(handler.timeout === undefined ? {} : { timeout: handler.timeout }),
      ...(handler.close === undefined ? {} : { close: handler.close }),
      ...(handler.handshake === undefined
        ? {}
        : { handshake: handler.handshake }),
    }
  }
}
