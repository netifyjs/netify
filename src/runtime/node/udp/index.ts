import { Buffer } from 'node:buffer'
import * as dgram from 'node:dgram'
import { isIP } from 'node:net'

import { RuntimeBytesHelper } from '../../bytes/index.ts'
import type {
  RuntimeUdpBufferKind,
  RuntimeUdpBufferResize,
  RuntimeUdpOptions,
  RuntimeUdpRemoteAddress,
  RuntimeUdpSocket,
} from '../../types/index.ts'

/**
 * Buffered datagram received before the UDP adapter finished setup
 */
type PendingNodeUdpDatagram = {
  /**
   * Received datagram bytes
   */
  readonly bytes: Uint8Array

  /**
   * Sender port
   */
  readonly port: number

  /**
   * Sender address
   */
  readonly address: string
}

/**
 * RuntimeUdpSocket adapter backed by node:dgram
 * @class
 */
export class NodeUdpSocketAdapter implements RuntimeUdpSocket {
  /**
   * Underlying Node datagram socket
   */
  private readonly raw: dgram.Socket

  /**
   * Connected peer address, or null
   */
  private readonly connected: RuntimeUdpRemoteAddress | null

  /**
   * Bound local address
   */
  private readonly boundHostname: string

  /**
   * Bound local port
   */
  private readonly boundPort: number

  /**
   * Error callback for asynchronous send failures, or null
   */
  private readonly onError:
    ((socket: RuntimeUdpSocket, error: Error) => void) | null

  /**
   * Bound callback for asynchronous send completion
   */
  private readonly onSendResult: (error: Error | null) => void

  /**
   * Whether the socket has been closed
   */
  private isClosed: boolean

  /**
   * @param raw bound Node dgram socket
   * @param hostname bound local interface
   * @param port bound local port
   * @param connected peer address if connected, or null
   * @param onError optional error callback
   */
  private constructor(
    raw: dgram.Socket,
    hostname: string,
    port: number,
    connected: RuntimeUdpRemoteAddress | null,
    onError: ((socket: RuntimeUdpSocket, error: Error) => void) | null,
  ) {
    this.raw = raw
    this.boundHostname = hostname
    this.boundPort = port
    this.connected = connected
    this.onError = onError
    this.isClosed = false
    this.onSendResult = (error: Error | null): void => {
      if (error === null || this.isClosed) return
      if ('code' in error && error.code === 'ECONNREFUSED') return

      this.onError?.(this, error)
    }
  }

  /**
   * Opens and binds a Node UDP socket, optionally connecting it to one peer
   * @param options bind address, optional peer and callbacks
   */
  public static async open(
    options: RuntimeUdpOptions,
  ): Promise<RuntimeUdpSocket> {
    const familyHost = options.hostname ?? options.connect?.hostname ?? ''
    const type = isIP(familyHost) === 6 ? 'udp6' : 'udp4'
    const socketOptions: dgram.SocketOptions = {
      /**
       * Address family
       */
      type,
      ...(options.receiveBufferSize === undefined
        ? {}
        : { recvBufferSize: options.receiveBufferSize }),
      ...(options.sendBufferSize === undefined
        ? {}
        : { sendBufferSize: options.sendBufferSize }),
    }
    const raw = dgram.createSocket(socketOptions)

    const handler = options.socket
    const onData = handler.data
    const onError = handler.error

    let adapter: NodeUdpSocketAdapter | null = null
    const setup: {
      readonly datagrams: PendingNodeUdpDatagram[]
      readonly errors: Error[]
      reject: ((error: Error) => void) | null
      failed: boolean
      closedEarly: boolean
    } = {
      datagrams: [],
      errors: [],
      reject: null,
      failed: false,
      closedEarly: false,
    }

    raw.on('error', (error: Error): void => {
      if (setup.reject !== null) {
        const reject = setup.reject
        setup.reject = null
        reject(error)
        return
      }

      if (setup.failed) return
      if (adapter !== null) {
        onError?.(adapter, error)
        return
      }

      setup.errors.push(error)
    })

    raw.once('close', (): void => {
      setup.closedEarly = true
      adapter?.markClosed()
    })

    if (onData !== undefined) {
      raw.on('message', (message: Buffer, remote: dgram.RemoteInfo): void => {
        if (adapter !== null) {
          onData(adapter, message, remote.port, remote.address)
          return
        }

        if (setup.failed) return

        setup.datagrams.push({
          bytes: message,
          port: remote.port,
          address: remote.address,
        })
      })
    }

    let local: { readonly address: string; readonly port: number }
    let connected: RuntimeUdpRemoteAddress | null = null
    try {
      await NodeUdpSocketAdapter.bindSocket(
        raw,
        options,
        (reject: ((error: Error) => void) | null): void => {
          setup.reject = reject
        },
      )

      if (options.connect !== undefined) {
        await NodeUdpSocketAdapter.connectSocket(
          raw,
          options.connect.port,
          options.connect.hostname,
          (reject: ((error: Error) => void) | null): void => {
            setup.reject = reject
          },
        )
        const remote = raw.remoteAddress()
        connected = {
          address: remote.address,
          port: remote.port,
        }
      }

      local = raw.address()
    } catch (error) {
      setup.failed = true
      setup.reject = null
      NodeUdpSocketAdapter.closeQuietly(raw)
      throw error
    }

    const created = new NodeUdpSocketAdapter(
      raw,
      local.address,
      local.port,
      connected,
      onError ?? null,
    )
    if (setup.closedEarly) created.markClosed()
    adapter = created

    if (setup.datagrams.length > 0 && onData !== undefined) {
      for (const datagram of setup.datagrams) {
        if (created.closed) break

        onData(created, datagram.bytes, datagram.port, datagram.address)
      }

      setup.datagrams.length = 0
    }

    if (setup.errors.length > 0 && onError !== undefined) {
      for (const error of setup.errors) {
        onError(created, error)
      }

      setup.errors.length = 0
    }

    return created
  }

  /**
   * Bound local address
   */
  public get hostname(): string {
    return this.boundHostname
  }

  /**
   * Bound local port
   */
  public get port(): number {
    return this.boundPort
  }

  /**
   * Whether the socket is closed
   */
  public get closed(): boolean {
    return this.isClosed
  }

  /**
   * Connected peer address, or null
   */
  public get remoteAddress(): RuntimeUdpRemoteAddress | null {
    return this.connected
  }

  /**
   * Sends one datagram
   * @param bytes datagram payload
   * @param port recipient port for unconnected sockets
   * @param hostname recipient host for unconnected sockets
   */
  public send(bytes: Uint8Array, port?: number, hostname?: string): boolean {
    if (this.isClosed) return false

    if (this.connected !== null) {
      const copy = NodeUdpSocketAdapter.copyPayload(bytes)
      this.raw.send(copy, this.onSendResult)
      return true
    }

    if (port === undefined || hostname === undefined) {
      throw new Error('Recipient is missing')
    }

    const copy = NodeUdpSocketAdapter.copyPayload(bytes)
    this.raw.send(copy, port, hostname, this.onSendResult)
    return true
  }

  /**
   * Sends a batch of datagrams, returning how many were submitted
   * @param packets payloads for connected sockets, or payload, port and host triples
   */
  public sendMany(packets: readonly (Uint8Array | number | string)[]): number {
    if (this.isClosed) return 0

    let sent = 0
    if (this.connected !== null) {
      for (const packet of packets) {
        if (!(packet instanceof Uint8Array)) continue
        if (!this.send(packet)) break

        sent += 1
      }

      return sent
    }

    for (let index = 0; index + 2 < packets.length; index += 3) {
      const payload = packets[index]
      const port = packets[index + 1]
      const hostname = packets[index + 2]
      if (
        !(payload instanceof Uint8Array) ||
        typeof port !== 'number' ||
        typeof hostname !== 'string'
      ) {
        throw new Error('Invalid UDP packet triple')
      }

      if (!this.send(payload, port, hostname)) break

      sent += 1
    }

    return sent
  }

  /**
   * Closes the UDP socket
   */
  public close(): void {
    if (this.isClosed) return

    this.isClosed = true
    this.raw.close()
  }

  /**
   * Toggles broadcast mode
   * @param enabled true to allow broadcast sends
   */
  public setBroadcast(enabled: boolean): void {
    this.raw.setBroadcast(enabled)
  }

  /**
   * Sets IP TTL
   * @param ttl hop count
   */
  public setTTL(ttl: number): void {
    this.raw.setTTL(ttl)
  }

  /**
   * Joins a multicast group
   * @param group multicast group address
   * @param interfaceAddress local interface address
   */
  public addMembership(group: string, interfaceAddress?: string): boolean {
    try {
      this.raw.addMembership(group, interfaceAddress)
      return true
    } catch {
      return false
    }
  }

  /**
   * Leaves a multicast group
   * @param group multicast group address
   * @param interfaceAddress local interface address
   */
  public dropMembership(group: string, interfaceAddress?: string): boolean {
    try {
      this.raw.dropMembership(group, interfaceAddress)
      return true
    } catch {
      return false
    }
  }

  /**
   * Resizes the receive or send kernel buffer and reports the granted size
   * @param kind receive or send buffer
   * @param size requested size in bytes
   */
  public resizeBuffer(
    kind: RuntimeUdpBufferKind,
    size: number,
  ): RuntimeUdpBufferResize | null {
    if (kind === 'receive') {
      this.raw.setRecvBufferSize(size)
      return { applied: this.raw.getRecvBufferSize() }
    }

    this.raw.setSendBufferSize(size)
    return { applied: this.raw.getSendBufferSize() }
  }

  /**
   * Marks the socket closed after Node emits close
   */
  private markClosed(): void {
    this.isClosed = true
  }

  /**
   * Copies bytes into a pooled Buffer for async send
   * @param bytes source payload
   */
  private static copyPayload(bytes: Uint8Array): Buffer {
    const length = bytes.length
    const copy = Buffer.allocUnsafe(length)
    if (length > 0) {
      RuntimeBytesHelper.shared.copyRange(bytes, copy, 0, 0, length)
    }

    return copy
  }

  /**
   * Closes a dgram socket without throwing if already closed
   * @param raw Node dgram socket
   */
  private static closeQuietly(raw: dgram.Socket): void {
    try {
      raw.close()
    } catch {
      return
    }
  }

  /**
   * Binds a Node dgram socket to the requested address and port
   * @param raw Node dgram socket
   * @param options bind options
   * @param setReject registers or clears the active setup reject handler
   */
  private static bindSocket(
    raw: dgram.Socket,
    options: RuntimeUdpOptions,
    setReject: (reject: ((error: Error) => void) | null) => void,
  ): Promise<void> {
    return new Promise<void>(
      (resolve: () => void, reject: (error: Error) => void): void => {
        const onListening = (): void => {
          setReject(null)
          resolve()
        }

        setReject((error: Error): void => {
          raw.removeListener('listening', onListening)
          reject(error)
        })

        raw.once('listening', onListening)

        const port = options.port ?? 0
        try {
          if (options.hostname === undefined) {
            raw.bind(port)
            return
          }

          raw.bind(port, options.hostname)
        } catch (error) {
          setReject(null)
          raw.removeListener('listening', onListening)
          reject(error instanceof Error ? error : new Error('UDP bind failed'))
        }
      },
    )
  }

  /**
   * Connects a Node dgram socket to a single remote peer
   * @param raw Node dgram socket
   * @param port peer port
   * @param hostname peer host
   * @param setReject registers or clears the active setup reject handler
   */
  private static connectSocket(
    raw: dgram.Socket,
    port: number,
    hostname: string,
    setReject: (reject: ((error: Error) => void) | null) => void,
  ): Promise<void> {
    return new Promise<void>(
      (resolve: () => void, reject: (error: Error) => void): void => {
        const onConnect = (): void => {
          setReject(null)
          resolve()
        }

        setReject((error: Error): void => {
          raw.removeListener('connect', onConnect)
          reject(error)
        })

        raw.once('connect', onConnect)
        try {
          raw.connect(port, hostname)
        } catch (error) {
          setReject(null)
          raw.removeListener('connect', onConnect)
          reject(
            error instanceof Error ? error : new Error('UDP connect failed'),
          )
        }
      },
    )
  }
}
