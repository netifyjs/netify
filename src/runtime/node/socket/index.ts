import { Buffer } from 'node:buffer'
import * as net from 'node:net'
import * as tls from 'node:tls'

import { RuntimeBytesHelper } from '../../bytes/index.ts'
import type {
  RuntimeConnectOptions,
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeSocket,
  RuntimeSocketHandler,
  RuntimeTlsOptions,
} from '../../types/index.ts'
import { NodeTlsConverter } from '../tls/index.ts'

/**
 * RuntimeSocket adapter backed by Node's net.Socket or tls.TLSSocket
 * @class
 */
export class NodeSocketAdapter<T> implements RuntimeSocket<T> {
  /**
   * Caller-owned state
   */
  public data: T

  /**
   * Underlying Node socket
   */
  private readonly raw: net.Socket

  /**
   * Whether the stream signalled write backpressure
   */
  private backpressured: boolean

  /**
   * @param raw Node TCP, Unix or TLS socket
   */
  public constructor(raw: net.Socket) {
    this.raw = raw
    this.data = undefined as T
    this.backpressured = false
  }

  /**
   * Peer IP address, or empty for Unix sockets
   */
  public get remoteAddress(): string {
    return this.raw.remoteAddress ?? ''
  }

  /**
   * Peer port number, or 0 for Unix sockets
   */
  public get remotePort(): number {
    return this.raw.remotePort ?? 0
  }

  /**
   * Clears the backpressure flag once Node emits drain
   */
  public markDrained(): void {
    this.backpressured = false
  }

  /**
   * Writes bytes to the socket, returning bytes accepted, 0 on backpressure or -1 on close
   * @param bytes payload to transmit
   */
  public write(bytes: Uint8Array): number {
    if (this.raw.destroyed || !this.raw.writable) return -1
    const length = bytes.length
    if (length === 0) return 0
    if (this.backpressured) return 0

    const copy = Buffer.allocUnsafe(length)
    RuntimeBytesHelper.shared.copyRange(bytes, copy, 0, 0, length)
    const accepted = this.raw.write(copy)
    if (!accepted) this.backpressured = true

    return length
  }

  /**
   * Writes a slice of an array to the socket
   * @param bytes source array
   * @param offset starting byte index
   * @param length byte count to write
   */
  public writeRange(bytes: Uint8Array, offset: number, length: number): number {
    if (this.raw.destroyed || !this.raw.writable) return -1
    if (length <= 0) return 0
    if (this.backpressured) return 0

    const start = Math.max(0, offset)
    const end = Math.min(bytes.length, start + length)
    const count = end - start
    if (count <= 0) return 0

    const copy = Buffer.allocUnsafe(count)
    RuntimeBytesHelper.shared.copyRange(bytes, copy, 0, start, end)
    const accepted = this.raw.write(copy)
    if (!accepted) this.backpressured = true

    return count
  }

  /**
   * Half-closes the writable side of the socket
   */
  public end(): void {
    this.raw.end()
  }

  /**
   * Immediately destroys the socket
   */
  public terminate(): void {
    this.raw.destroy()
  }

  /**
   * Pauses inbound reads
   */
  public pause(): void {
    this.raw.pause()
  }

  /**
   * Resumes inbound reads
   */
  public resume(): void {
    this.raw.resume()
  }

  /**
   * Toggles TCP_NODELAY
   * @param enabled true to disable Nagle coalescing
   */
  public setNoDelay(enabled: boolean): void {
    this.raw.setNoDelay(enabled)
  }

  /**
   * Toggles TCP keep-alive probes
   * @param enabled true to enable probes
   */
  public setKeepAlive(enabled: boolean): void {
    this.raw.setKeepAlive(enabled)
  }

  /**
   * Sets the socket inactivity timeout in seconds
   * @param seconds idle limit, 0 to disable
   */
  public timeout(seconds: number): void {
    this.raw.setTimeout(seconds * 1000)
  }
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
    const converted = await NodeTlsConverter.from(tlsOptions).toServerOptions()
    const server = tls.createServer(converted, (raw: tls.TLSSocket): void => {
      active.add(raw)
      raw.once('close', (): void => {
        active.delete(raw)
      })
      const adapter = new NodeSocketAdapter<T>(raw)
      this.wireSocket<T>(raw, adapter, options.socket)
      options.socket.open?.(adapter)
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
          if (settled) return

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
            ? net.createConnection({ path: options.unix })
            : net.createConnection({
                host: options.hostname,
                port: options.port,
              })
        const adapter = new NodeSocketAdapter<T>(raw)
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
            ? tls.connect({ ...converted, path: options.unix })
            : tls.connect({
                ...converted,
                host: options.hostname,
                port: options.port,
                ...(defaultServerName === undefined
                  ? {}
                  : { servername: defaultServerName }),
              })
        const adapter = new NodeSocketAdapter<T>(raw)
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
   * @param value raw authorization error value
   */
  private static toAuthorizationError(value: unknown): Error | null {
    if (value === null || value === undefined) return null
    if (value instanceof Error) return value
    if (typeof value === 'string') return new Error(value)

    return new Error('TLS authorization failed')
  }
}
