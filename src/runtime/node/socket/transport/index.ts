import * as net from 'node:net'
import * as tls from 'node:tls'
import type { Buffer } from 'node:buffer'

import type {
  RuntimeConnectOptions,
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeSocket,
  RuntimeSocketHandler,
  RuntimeTlsOptions,
} from '../../../types/index.ts'
import { NodeTlsConverter } from '../../tls/index.ts'
import { NodeSocketAdapter } from '../adapter/index.ts'

/**
 * Pending pre-handshake admission slot held by a raw TCP socket
 */
type RawAdmission = {
  /**
   * Releases the admission slot once
   */
  readonly release: () => void

  /**
   * Whether ownership moved to the secure socket
   */
  transferred: boolean

  /**
   * Hears that its socket opened, or null
   */
  opened: (() => void) | null
}

/**
 * Opens TCP, Unix and TLS streams on Node
 * @class
 */
export class NodeStreamTransport {
  /**
   * Shared encoder for string socket chunks
   */
  private readonly encoder: TextEncoder

  /**
   * Sets up a stream transport helper
   */
  public constructor() {
    this.encoder = new TextEncoder()
  }

  /**
   * Starts a TCP, Unix or TLS server
   * @param options bind settings and socket callbacks
   */
  public listen<T>(options: RuntimeListenOptions<T>): Promise<RuntimeListener> {
    if (options.tls !== undefined) {
      return this.listenTls<T>(options, options.tls)
    }

    return this.listenPlain<T>(options)
  }

  /**
   * Dials a TCP, Unix or TLS peer
   * @param options target settings and socket callbacks
   */
  public connect<T>(
    options: RuntimeConnectOptions<T>,
  ): Promise<RuntimeSocket<T>> {
    if (options.tls !== undefined) {
      return this.connectTls<T>(options, options.tls)
    }

    return this.connectPlain<T>(options)
  }

  /**
   * Opens a plain TCP or Unix server
   * @param options bind settings and socket callbacks
   */
  private listenPlain<T>(
    options: RuntimeListenOptions<T>,
  ): Promise<RuntimeListener> {
    const active = new Set<net.Socket>()
    const server = net.createServer(
      {
        /**
         * Match Bun full close behaviour
         */
        allowHalfOpen: false,
      },
      (raw: net.Socket): void => {
        active.add(raw)
        raw.once('close', (): void => {
          active.delete(raw)
        })
        const adapter = new NodeSocketAdapter<T>(raw)
        this.wireSocket<T>(raw, adapter, options.socket)
        options.socket.open?.(adapter)
      },
    )

    return this.bindServer(server, active, options, undefined)
  }

  /**
   * Opens a TLS server with in-place reload support
   * @param options bind settings and socket callbacks
   * @param tlsOptions starting certificates
   */
  private async listenTls<T>(
    options: RuntimeListenOptions<T>,
    tlsOptions: RuntimeTlsOptions,
  ): Promise<RuntimeListener> {
    const active = new Set<net.Socket>()
    const pendingRaw = new Map<string, RawAdmission[]>()
    const onRawConnection = options.onRawConnection
    const converted = await NodeTlsConverter.from(tlsOptions).toServerOptions()
    const server = tls.createServer(converted, (raw: tls.TLSSocket): void => {
      let admission: RawAdmission | undefined = undefined
      if (onRawConnection !== undefined) {
        const key = `${raw.remoteAddress ?? ''}:${String(raw.remotePort ?? 0)}`
        const queue = pendingRaw.get(key)
        admission = queue?.shift()
        if (queue?.length === 0) {
          pendingRaw.delete(key)
        }

        if (admission !== undefined) admission.transferred = true
      }

      active.add(raw)
      raw.once('close', (): void => {
        active.delete(raw)
        if (options.socket.open === undefined) admission?.release()
      })
      const adapter = new NodeSocketAdapter<T>(raw)
      this.wireSocket<T>(raw, adapter, options.socket)
      options.socket.open?.(adapter)
      admission?.opened?.()
      if (tlsOptions.requestCert === true) {
        const authorizationError = raw.authorized
          ? null
          : NodeStreamTransport.toAuthorizationError(raw.authorizationError)
        options.socket.handshake?.(adapter, raw.authorized, authorizationError)
        return
      }

      options.socket.handshake?.(adapter, true, null)
    })

    server.on('connection', (raw: net.Socket): void => {
      if (raw.destroyed) return

      if (onRawConnection !== undefined) {
        const remoteAddress = raw.remoteAddress ?? ''
        let opened: (() => void) | null = null
        const release = onRawConnection(remoteAddress, {
          /**
           * Cuts it off
           */
          cut: (): void => {
            raw.destroy()
          },
          /**
           * Passes the end of the connection on
           * @param listener hears about it
           */
          onClose: (listener: () => void): void => {
            raw.once('close', listener)
          },
          /**
           * Passes the open socket on
           * @param listener hears about it
           */
          onOpen: (listener: () => void): void => {
            opened = listener
          },
        })
        if (release === false) {
          raw.destroy()
          return
        }

        let released = false
        const entry: RawAdmission = {
          release: (): void => {
            if (released) return

            released = true
            release()
          },
          transferred: false,
          opened,
        }
        const key = `${remoteAddress}:${String(raw.remotePort ?? 0)}`
        let queue = pendingRaw.get(key)
        if (queue === undefined) {
          queue = []
          pendingRaw.set(key, queue)
        }

        queue.push(entry)
        raw.once('close', (): void => {
          const current = pendingRaw.get(key)
          if (current !== undefined) {
            const index = current.indexOf(entry)
            if (index !== -1) current.splice(index, 1)
            if (current.length === 0) pendingRaw.delete(key)
          }

          if (!entry.transferred) entry.release()
        })
      }

      active.add(raw)
      raw.once('close', (): void => {
        active.delete(raw)
      })
    })

    server.on('tlsClientError', (error: Error, raw: tls.TLSSocket): void => {
      const adapter = new NodeSocketAdapter<T>(raw)
      options.socket.handshake?.(adapter, false, error)
    })

    const reloadTls = (nextTls: RuntimeTlsOptions): void => {
      const nextContext = NodeTlsConverter.from(nextTls).toSecureContextSync()
      server.setSecureContext(nextContext)
    }

    return this.bindServer(server, active, options, reloadTls)
  }

  /**
   * Binds a server and resolves once listening
   * @param server created server
   * @param active open sockets
   * @param options bind address
   * @param reloadTls optional TLS reloader
   */
  private bindServer<T>(
    server: net.Server,
    active: Set<net.Socket>,
    options: RuntimeListenOptions<T>,
    reloadTls: ((tls: RuntimeTlsOptions) => void) | undefined,
  ): Promise<RuntimeListener> {
    return new Promise<RuntimeListener>(
      (
        resolve: (listener: RuntimeListener) => void,
        reject: (error: Error) => void,
      ): void => {
        let settled = false

        server.on('error', (error: Error): void => {
          if (settled) {
            options.onError?.(error)
            return
          }

          settled = true
          reject(error)
        })

        const onListening = (): void => {
          if (settled) return

          settled = true
          const address = server.address()
          const hostname =
            typeof address === 'string'
              ? address
              : (address?.address ??
                ('unix' in options
                  ? options.unix
                  : (options.hostname ?? '0.0.0.0')))
          const port =
            typeof address === 'string'
              ? 0
              : (address?.port ?? ('unix' in options ? 0 : options.port))

          resolve({
            hostname,
            port,
            stop: (closeActiveConnections?: boolean): void => {
              server.close()
              if (closeActiveConnections === true) {
                for (const socket of active) {
                  socket.destroy()
                }
              }
            },
            ...(reloadTls === undefined ? {} : { reloadTls }),
          })
        }

        if ('unix' in options) {
          server.listen(options.unix, onListening)
          return
        }

        const listenOptions: net.ListenOptions = {
          /**
           * Interface to bind
           */
          host: options.hostname ?? '0.0.0.0',
          /**
           * Port to bind
           */
          port: options.port,
          ...(options.reusePort === true ? { reusePort: true } : {}),
        }
        server.listen(listenOptions, onListening)
      },
    )
  }

  /**
   * Dials a plain TCP or Unix socket
   * @param options target address and callbacks
   */
  private connectPlain<T>(
    options: RuntimeConnectOptions<T>,
  ): Promise<RuntimeSocket<T>> {
    return new Promise<RuntimeSocket<T>>(
      (
        resolve: (socket: RuntimeSocket<T>) => void,
        reject: (error: Error) => void,
      ): void => {
        const raw =
          'unix' in options
            ? net.createConnection({
                /**
                 * Unix socket path
                 */
                path: options.unix,
              })
            : net.createConnection({
                /**
                 * Peer hostname
                 */
                host: options.hostname,
                /**
                 * Peer port
                 */
                port: options.port,
              })
        const adapter = new NodeSocketAdapter<T>(raw)
        NodeStreamTransport.abandon(raw, options.signal)
        let settled = false

        const onConnectError = (error: Error): void => {
          if (settled) return

          settled = true
          raw.removeListener('close', onPrematureClose)
          raw.removeListener('connect', onConnect)
          options.socket.connectError?.(adapter, error)
          reject(error)
        }

        const onPrematureClose = (): void => {
          if (settled) return

          settled = true
          raw.removeListener('connect', onConnect)
          const error = new Error('Connection closed before open')
          options.socket.connectError?.(adapter, error)
          reject(error)
        }

        const onConnect = (): void => {
          if (settled) return

          settled = true
          raw.removeListener('error', onConnectError)
          raw.removeListener('close', onPrematureClose)
          this.wireSocket<T>(raw, adapter, options.socket)
          options.socket.open?.(adapter)
          resolve(adapter)
        }

        raw.on('error', onConnectError)
        raw.once('close', onPrematureClose)
        raw.once('connect', onConnect)
      },
    )
  }

  /**
   * Dials a TLS socket
   * @param options target address and callbacks
   * @param tlsOptions client certificates
   */
  private async connectTls<T>(
    options: RuntimeConnectOptions<T>,
    tlsOptions: RuntimeTlsOptions,
  ): Promise<RuntimeSocket<T>> {
    const converted = await NodeTlsConverter.from(tlsOptions).toClientOptions()
    return new Promise<RuntimeSocket<T>>(
      (
        resolve: (socket: RuntimeSocket<T>) => void,
        reject: (error: Error) => void,
      ): void => {
        const defaultServerName =
          !('unix' in options) &&
          tlsOptions.serverName === undefined &&
          net.isIP(options.hostname) === 0
            ? options.hostname
            : undefined
        const raw =
          'unix' in options
            ? tls.connect({
                ...converted,
                /**
                 * Unix socket path
                 */
                path: options.unix,
              })
            : tls.connect({
                ...converted,
                /**
                 * Peer hostname
                 */
                host: options.hostname,
                /**
                 * Peer port
                 */
                port: options.port,
                ...(defaultServerName === undefined
                  ? {}
                  : { servername: defaultServerName }),
              })
        const adapter = new NodeSocketAdapter<T>(raw)
        NodeStreamTransport.abandon(raw, options.signal)
        let tcpConnected = false
        let settled = false

        const onTcpConnect = (): void => {
          tcpConnected = true
        }

        const failConnect = (error: Error): void => {
          if (settled) return

          settled = true
          raw.removeListener('connect', onTcpConnect)
          raw.removeListener('close', onPrematureClose)
          raw.removeListener('secureConnect', onSecureConnect)
          if (tcpConnected) {
            options.socket.handshake?.(adapter, false, error)
          } else {
            options.socket.connectError?.(adapter, error)
          }

          reject(error)
        }

        const onConnectError = (error: Error): void => {
          failConnect(error)
        }

        const onPrematureClose = (): void => {
          failConnect(new Error('Connection closed before open'))
        }

        const onSecureConnect = (): void => {
          if (settled) return

          settled = true
          raw.removeListener('connect', onTcpConnect)
          raw.removeListener('error', onConnectError)
          raw.removeListener('close', onPrematureClose)
          this.wireSocket<T>(raw, adapter, options.socket)
          options.socket.open?.(adapter)
          options.socket.handshake?.(adapter, true, null)
          resolve(adapter)
        }

        raw.once('connect', onTcpConnect)
        raw.on('error', onConnectError)
        raw.once('close', onPrematureClose)
        raw.once('secureConnect', onSecureConnect)
      },
    )
  }

  /**
   * Drops a socket once its connect is called off
   * @param raw Node socket
   * @param signal gives up on the connection
   */
  private static abandon(
    raw: net.Socket,
    signal: AbortSignal | undefined,
  ): void {
    const drop = (): void => {
      raw.destroy()
    }

    if (signal?.aborted === true) drop()
    else signal?.addEventListener('abort', drop, { once: true })
  }

  /**
   * Wires data, drain, timeout, error and close events
   * @param raw Node socket
   * @param adapter socket wrapper
   * @param handler caller callbacks
   */
  private wireSocket<T>(
    raw: net.Socket,
    adapter: NodeSocketAdapter<T>,
    handler: RuntimeSocketHandler<T>,
  ): void {
    let lastError: Error | undefined = undefined
    const onData = handler.data
    const onDrain = handler.drain
    const onTimeout = handler.timeout
    const onError = handler.error
    const onClose = handler.close

    if (onData !== undefined) {
      raw.on('data', (chunk: Buffer | string): void => {
        const bytes: Uint8Array =
          typeof chunk === 'string' ? this.encoder.encode(chunk) : chunk
        onData(adapter, bytes)
      })
    } else {
      raw.resume()
    }

    raw.on('drain', (): void => {
      adapter.markDrained()
      onDrain?.(adapter)
    })

    if (onTimeout !== undefined) {
      raw.on('timeout', (): void => {
        onTimeout(adapter)
      })
    }

    raw.on('error', (error: Error): void => {
      lastError = error
      onError?.(adapter, error)
    })

    if (onClose !== undefined) {
      raw.once('close', (hadError: boolean): void => {
        onClose(adapter, hadError ? lastError : undefined)
      })
    }
  }

  /**
   * Converts Node TLS authorizationError into an Error instance, or null
   * @param value raw authorisation error value
   */
  private static toAuthorizationError(value: unknown): Error | null {
    if (value === null || value === undefined) return null
    if (value instanceof Error) return value
    if (typeof value === 'string') return new Error(value)

    return new Error('TLS authorization failed')
  }
}
