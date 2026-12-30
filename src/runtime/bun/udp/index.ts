import { RuntimeBytesHelper } from '../../bytes/index.ts'
import type { RuntimeUdpRemoteAddress } from '../../types/udp/address/index.ts'
import type { RuntimeUdpBufferKind } from '../../types/udp/kind/index.ts'
import type { RuntimeUdpOptions } from '../../types/udp/options/index.ts'
import type { RuntimeUdpBufferResize } from '../../types/udp/resize/index.ts'
import type { RuntimeUdpSocket } from '../../types/udp/socket/index.ts'
import { BunSocketBuffers } from '../buffers/index.ts'
import type { BunGlobal } from '../native/global/index.ts'
import type { NativeBunUdpSocket } from '../native/udp/index.ts'

/**
 * Buffered datagram received before the UDP adapter finished setup
 */
export type PendingBunUdpDatagram = {
  /**
   * Copied datagram bytes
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
 * Wrapper around a native Bun UDP socket
 * @class
 */
export class BunUdpSocketAdapter implements RuntimeUdpSocket {
  /**
   * Bun's flag for sharing a port, node:dgram passes the same one
   */
  private static readonly reusePort: number = 4

  /**
   * Underlying Bun UDP socket
   */
  private readonly raw: NativeBunUdpSocket

  /**
   * Connected peer address, or null
   */
  private readonly connected: RuntimeUdpRemoteAddress | null

  /**
   * @param raw native Bun UDP socket
   * @param connected peer address, or null
   */
  public constructor(
    raw: NativeBunUdpSocket,
    connected: RuntimeUdpRemoteAddress | null,
  ) {
    this.raw = raw
    this.connected = connected
  }

  /**
   * Opens a bound or connected UDP socket via Bun.udpSocket
   * @param bun native Bun namespace
   * @param options bind settings, optional peer and callbacks
   */
  public static async open(
    bun: BunGlobal,
    options: RuntimeUdpOptions,
  ): Promise<RuntimeUdpSocket> {
    const handler = options.socket
    const onData = handler.data
    const onDrain = handler.drain
    const onError = handler.error

    let adapter: BunUdpSocketAdapter | null = null
    const pending: {
      readonly datagrams: PendingBunUdpDatagram[]
      drain: boolean
      readonly errors: Error[]
    } = {
      datagrams: [],
      drain: false,
      errors: [],
    }

    const socketHandler: Record<string, unknown> = {}
    if (onData !== undefined) {
      socketHandler['data'] = (
        _socket: NativeBunUdpSocket,
        bytes: Uint8Array,
        port: number,
        address: string,
      ): void => {
        if (adapter !== null) {
          onData(adapter, bytes, port, address)
          return
        }

        pending.datagrams.push({
          bytes: RuntimeBytesHelper.copyOf(bytes),
          port,
          address,
        })
      }
    }

    if (onDrain !== undefined) {
      socketHandler['drain'] = (): void => {
        if (adapter !== null) {
          onDrain(adapter)
          return
        }

        pending.drain = true
      }
    }

    if (onError !== undefined) {
      socketHandler['error'] = (
        _socket: NativeBunUdpSocket,
        error: Error,
      ): void => {
        if (adapter !== null) {
          onError(adapter, error)
          return
        }

        pending.errors.push(error)
      }
    }

    const raw = await bun.udpSocket({
      /**
       * Local interface
       */
      hostname: options.hostname ?? '0.0.0.0',
      /**
       * Local port
       */
      port: options.port ?? 0,
      /**
       * Uint8Array payloads
       */
      binaryType: 'uint8array',
      ...(options.reusePort === true
        ? { flags: BunUdpSocketAdapter.reusePort }
        : {}),
      ...(options.connect === undefined ? {} : { connect: options.connect }),
      /**
       * Datagram callbacks
       */
      socket: socketHandler,
    })

    const connected: RuntimeUdpRemoteAddress | null =
      options.connect === undefined
        ? null
        : {
            address: raw.remoteAddress?.address ?? options.connect.hostname,
            port: raw.remoteAddress?.port ?? options.connect.port,
          }
    const created = new BunUdpSocketAdapter(raw, connected)

    try {
      if (options.receiveBufferSize !== undefined) {
        created.resizeBuffer('receive', options.receiveBufferSize)
      }

      if (options.sendBufferSize !== undefined) {
        created.resizeBuffer('send', options.sendBufferSize)
      }
    } catch (error) {
      raw.close()
      throw error
    }

    adapter = created

    if (pending.datagrams.length > 0 && onData !== undefined) {
      for (const datagram of pending.datagrams) {
        if (created.closed) break

        onData(created, datagram.bytes, datagram.port, datagram.address)
      }

      pending.datagrams.length = 0
    }

    if (pending.drain && onDrain !== undefined && !created.closed) {
      onDrain(created)
    }

    if (pending.errors.length > 0 && onError !== undefined) {
      for (const error of pending.errors) {
        onError(created, error)
      }

      pending.errors.length = 0
    }

    return created
  }

  /**
   * Bound local address
   */
  public get hostname(): string {
    return this.raw.hostname
  }

  /**
   * Bound local port
   */
  public get port(): number {
    return this.raw.port
  }

  /**
   * Whether the socket is closed
   */
  public get closed(): boolean {
    return this.raw.closed
  }

  /**
   * Connected peer address, or null
   */
  public get remoteAddress(): RuntimeUdpRemoteAddress | null {
    return this.connected ?? this.raw.remoteAddress ?? null
  }

  /**
   * Sends one datagram
   * @param bytes datagram payload
   * @param port recipient port
   * @param hostname recipient host
   */
  public send(bytes: Uint8Array, port?: number, hostname?: string): boolean {
    if (this.connected !== null) return this.raw.send(bytes)
    if (port === undefined || hostname === undefined) {
      throw new Error('Recipient is missing')
    }

    return this.raw.send(bytes, port, hostname)
  }

  /**
   * Sends a batch of datagrams
   * @param packets payloads or triples
   */
  public sendMany(packets: readonly (Uint8Array | number | string)[]): number {
    return this.raw.sendMany(packets)
  }

  /**
   * Closes the UDP socket
   */
  public close(): void {
    this.raw.close()
  }

  /**
   * Toggles UDP broadcast mode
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
    return this.raw.addMembership(group, interfaceAddress)
  }

  /**
   * Leaves a multicast group
   * @param group multicast group address
   * @param interfaceAddress local interface address
   */
  public dropMembership(group: string, interfaceAddress?: string): boolean {
    return this.raw.dropMembership(group, interfaceAddress)
  }

  /**
   * Resizes a kernel socket buffer via bun:ffi
   * @param kind receive or send buffer
   * @param size requested size in bytes
   */
  public resizeBuffer(
    kind: RuntimeUdpBufferKind,
    size: number,
  ): RuntimeUdpBufferResize | null {
    const descriptor = this.raw.fd
    if (typeof descriptor !== 'number') return null

    const applied = BunSocketBuffers.of(descriptor).resize(kind, size)
    return { applied }
  }
}
