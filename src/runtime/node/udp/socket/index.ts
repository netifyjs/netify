import * as dgram from 'node:dgram'
import { Buffer } from 'node:buffer'
import { isIP } from 'node:net'

import { RuntimeBytesHelper } from '../../../bytes/helper/index.ts'
import type {
  RuntimeUdpBufferKind,
  RuntimeUdpBufferResize,
  RuntimeUdpOptions,
  RuntimeUdpRemoteAddress,
  RuntimeUdpSocket,
} from '../../../types/index.ts'
import { NodeUdpBinder } from '../binder/index.ts'

/**
 * Buffered datagram received before the UDP adapter finished setup
 */
export type PendingNodeUdpDatagram = {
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
   * Bytes stuck in the socket before sends are refused
   */
  private static readonly queueLimit: number = 256 * 1024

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
   * Called once a stuck socket has room again, or null
   */
  private readonly onDrain: ((socket: RuntimeUdpSocket) => void) | null

  /**
   * Bound callback for asynchronous send completion
   */
  private readonly onSendResult: (error: Error | null) => void

  /**
   * Whether the socket has been closed
   */
  private isClosed: boolean

  /**
   * Whether the underlying dgram socket has been closed
   */
  private rawClosed: boolean

  /**
   * Whether a send was refused and the queue hasn't emptied since
   */
  private stuck: boolean

  /**
   * Waits for the last sends of a closed socket, or null
   */
  private leaving: PromiseWithResolvers<undefined> | null

  /**
   * Bytes handed to dgram since the last completed send
   */
  private handed: number

  /**
   * Sends dgram hasn't settled yet
   */
  private unsettled: number

  /**
   * @param raw bound Node dgram socket
   * @param hostname bound local interface
   * @param port bound local port
   * @param connected peer address if connected, or null
   * @param onError optional error callback
   * @param onDrain optional drain callback
   */
  private constructor(
    raw: dgram.Socket,
    hostname: string,
    port: number,
    connected: RuntimeUdpRemoteAddress | null,
    onError: ((socket: RuntimeUdpSocket, error: Error) => void) | null,
    onDrain: ((socket: RuntimeUdpSocket) => void) | null,
  ) {
    this.raw = raw
    this.boundHostname = hostname
    this.boundPort = port
    this.connected = connected
    this.onError = onError
    this.onDrain = onDrain
    this.isClosed = false
    this.rawClosed = false
    this.stuck = false
    this.leaving = null
    this.handed = 0
    this.unsettled = 0
    this.onSendResult = (error: Error | null): void => {
      this.unsettled -= 1
      if (this.unsettled === 0) this.handed = 0
      if (this.isClosed) {
        if (this.unsettled === 0 && !this.rawClosed) {
          this.release()
        }

        return
      }

      if (error !== null) this.sendFailed(error)
      if (this.stuck) this.recover()
    }
  }

  /**
   * Opens and binds a Node UDP socket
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
      ...(options.reusePort === true ? { reusePort: true } : {}),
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
    const onDrain = handler.drain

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

    const binder = new NodeUdpBinder(raw)
    let local: { readonly address: string; readonly port: number }
    let connected: RuntimeUdpRemoteAddress | null = null
    try {
      await binder.bind(
        options,
        (reject: ((error: Error) => void) | null): void => {
          setup.reject = reject
        },
      )

      if (options.connect !== undefined) {
        await binder.connect(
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
      binder.closeQuietly()
      throw error
    }

    const created = new NodeUdpSocketAdapter(
      raw,
      local.address,
      local.port,
      connected,
      onError ?? null,
      onDrain ?? null,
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
   * Settles once the last sends are out and the port is free, or null if it is
   */
  public get released(): Promise<void> | null {
    if (this.rawClosed) return null

    this.leaving ??= Promise.withResolvers<undefined>()
    return this.leaving.promise
  }

  /**
   * Connected peer address, or null
   */
  public get remoteAddress(): RuntimeUdpRemoteAddress | null {
    return this.connected
  }

  /**
   * Sends a copy of one datagram
   * @param bytes datagram payload
   * @param port recipient port for unconnected sockets
   * @param hostname recipient host for unconnected sockets
   */
  public send(bytes: Uint8Array, port?: number, hostname?: string): boolean {
    if (!this.hasRoom()) return false

    const length = bytes.byteLength
    const copy = Buffer.allocUnsafe(length)
    RuntimeBytesHelper.copyBytes(bytes, 0, copy, 0, length)
    return this.dispatchOwned(copy, port, hostname)
  }

  /**
   * Sends one owned datagram without copying
   * @param bytes immutable datagram payload
   * @param port recipient port for unconnected sockets
   * @param hostname recipient host for unconnected sockets
   */
  public sendOwned(
    bytes: Uint8Array,
    port?: number,
    hostname?: string,
  ): boolean {
    if (!this.hasRoom()) return false

    return this.dispatchOwned(bytes, port, hostname)
  }

  /**
   * Hands an already checked owned datagram to dgram
   * @param bytes immutable datagram payload
   * @param port recipient port for unconnected sockets
   * @param hostname recipient host for unconnected sockets
   */
  private dispatchOwned(
    bytes: Uint8Array,
    port?: number,
    hostname?: string,
  ): boolean {
    if (this.connected !== null) {
      this.raw.send(bytes, this.onSendResult)
      this.note(bytes.byteLength)
      return true
    }

    if (port === undefined || hostname === undefined) {
      throw new Error('Recipient is missing')
    }

    this.raw.send(bytes, port, hostname, this.onSendResult)
    this.note(bytes.byteLength)
    return true
  }

  /**
   * Sends a batch of datagrams
   * @param packets payloads or target triples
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

    let original: Uint8Array | null = null
    let copy: Uint8Array = Buffer.alloc(0)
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

      if (payload !== original) {
        original = payload
        const length = payload.byteLength
        const cloned = Buffer.allocUnsafe(length)
        RuntimeBytesHelper.copyBytes(payload, 0, cloned, 0, length)
        copy = cloned
      }

      if (!this.sendOwned(copy, port, hostname)) break

      sent += 1
    }

    return sent
  }

  /**
   * Closes the UDP socket after the sends already made
   */
  public close(): void {
    if (this.isClosed) return

    this.isClosed = true
    if (this.unsettled === 0 && !this.rawClosed) {
      this.release()
    }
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
   * Resizes the receive or send kernel buffer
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
    this.rawClosed = true
    this.leaving?.resolve(undefined)
  }

  /**
   * Closes the socket under this one
   */
  private release(): void {
    this.rawClosed = true
    this.raw.close()
    this.leaving?.resolve(undefined)
  }

  /**
   * Counts a datagram on its way to dgram
   * @param length its size in bytes
   */
  private note(length: number): void {
    this.handed += length
    this.unsettled += 1
  }

  /**
   * Whether the socket can take another datagram
   */
  private hasRoom(): boolean {
    if (this.isClosed || this.stuck) return false
    if (this.unsettled === 0) return true

    const queued = this.raw.getSendQueueSize() + this.handed
    if (queued <= NodeUdpSocketAdapter.queueLimit) return true

    this.stuck = true
    return false
  }

  /**
   * Takes sends again once half the limit has gone out
   */
  private recover(): void {
    const left = this.raw.getSendQueueSize()
    if (left > NodeUdpSocketAdapter.queueLimit / 2) return

    this.stuck = false
    this.onDrain?.(this)
  }

  /**
   * Reports a datagram that never left
   * @param error why it failed
   */
  private sendFailed(error: Error): void {
    if ('code' in error && error.code === 'ECONNREFUSED') return

    this.onError?.(this, error)
  }
}
