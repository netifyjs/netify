import { createRequire } from 'node:module'

import { RuntimeBytesHelper } from '../bytes/index.ts'
import type {
  RuntimeAdapter,
  RuntimeBytes,
  RuntimeConnectOptions,
  RuntimeHeadersInit,
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeProcess,
  RuntimeServeWebSocketOptions,
  RuntimeSocket,
  RuntimeSocketHandler,
  RuntimeSpawnOptions,
  RuntimeThread,
  RuntimeThreadOptions,
  RuntimeTlsOptions,
  RuntimeUdpBufferKind,
  RuntimeUdpBufferResize,
  RuntimeUdpOptions,
  RuntimeUdpRemoteAddress,
  RuntimeUdpSocket,
  RuntimeWebSocket,
  RuntimeWebSocketServer,
  RuntimeWebSocketUpgradeOptions,
  RuntimeWorkerChannel,
  RuntimeXmlDocument,
} from '../types/index.ts'
import { BunSocketBuffers } from './buffers/index.ts'

/**
 * Structural shape of a native Bun TCP or Unix socket
 */
type NativeBunSocket<T> = {
  /**
   * User data slot on the Bun socket
   */
  data: T

  /**
   * Peer IP address
   */
  readonly remoteAddress: unknown

  /**
   * Peer port number
   */
  readonly remotePort: number

  /**
   * Writes bytes or a slice to the socket
   */
  write(data: Uint8Array, byteOffset?: number, byteLength?: number): number

  /**
   * Half-closes the socket
   */
  end(): void

  /**
   * Destroys the socket immediately
   */
  terminate(): void

  /**
   * Pauses reads
   */
  pause(): void

  /**
   * Resumes reads
   */
  resume(): void

  /**
   * Sets TCP_NODELAY
   */
  setNoDelay(enabled?: boolean): void

  /**
   * Sets TCP keep-alive
   */
  setKeepAlive(enabled?: boolean): void

  /**
   * Sets idle timeout in seconds
   */
  timeout(seconds: number): void
}

/**
 * Structural shape of a native Bun socket handler
 */
type NativeBunSocketHandler<T> = {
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
 * Structural shape of a native Bun listener
 */
type NativeBunListener = {
  /**
   * Bound interface
   */
  readonly hostname?: string

  /**
   * Bound port
   */
  readonly port?: number

  /**
   * Stops the listener
   */
  stop(closeActiveConnections?: boolean): void
}

/**
 * Structural shape of a native Bun UDP socket
 */
type NativeBunUdpSocket = {
  /**
   * Bound local address
   */
  readonly hostname: string

  /**
   * Bound local port
   */
  readonly port: number

  /**
   * Whether the socket is closed
   */
  readonly closed: boolean

  /**
   * Connected peer address if connected
   */
  readonly remoteAddress?: RuntimeUdpRemoteAddress

  /**
   * Underlying file descriptor
   */
  readonly fd?: number

  /**
   * Sends one datagram
   */
  send(data: Uint8Array, port?: number, hostname?: string): boolean

  /**
   * Sends a batch of datagrams
   */
  sendMany(packets: readonly (Uint8Array | number | string)[]): number

  /**
   * Closes the socket
   */
  close(): void

  /**
   * Toggles broadcast mode
   */
  setBroadcast(enabled: boolean): void

  /**
   * Sets IP TTL
   */
  setTTL(ttl: number): void

  /**
   * Joins a multicast group
   */
  addMembership(group: string, interfaceAddress?: string): boolean

  /**
   * Leaves a multicast group
   */
  dropMembership(group: string, interfaceAddress?: string): boolean
}

/**
 * Internal wrapper stored in a Bun ServerWebSocket data slot
 */
type BunWebSocketSlot<T> = {
  /**
   * Caller-provided state
   */
  state: T

  /**
   * Cached RuntimeWebSocket wrapper, or null
   */
  adapter: BunWebSocketAdapter<T> | null
}

/**
 * Structural shape of a native Bun ServerWebSocket
 */
type NativeBunServerWebSocket<T> = {
  /**
   * Slot carrying user state and cached adapter
   */
  data: BunWebSocketSlot<T>

  /**
   * Peer IP address
   */
  readonly remoteAddress: string

  /**
   * WebSocket ready state
   */
  readonly readyState: number

  /**
   * Sends a binary frame
   */
  sendBinary(bytes: Uint8Array): number

  /**
   * Sends a text frame
   */
  sendText(text: string): number

  /**
   * Sends a ping frame
   */
  ping(bytes?: Uint8Array): number

  /**
   * Sends a pong frame
   */
  pong(bytes?: Uint8Array): number

  /**
   * Initiates a close handshake
   */
  close(code?: number, reason?: string): void

  /**
   * Destroys the connection
   */
  terminate(): void

  /**
   * Batches writes within callback
   */
  cork(callback: () => void): void

  /**
   * Subscribes to a topic
   */
  subscribe(topic: string): void

  /**
   * Unsubscribes from a topic
   */
  unsubscribe(topic: string): void

  /**
   * Reports whether subscribed to a topic
   */
  isSubscribed(topic: string): boolean

  /**
   * Queued outbound bytes
   */
  getBufferedAmount(): number

  /**
   * Publishes to other topic subscribers
   */
  publish(topic: string, message: Uint8Array | string): number

  /**
   * Pauses incoming frames
   */
  pause(): void

  /**
   * Resumes incoming frames
   */
  resume(): void
}

/**
 * Structural shape of a native Bun HTTP and WebSocket server
 */
type NativeBunServer<T> = {
  /**
   * Bound interface
   */
  readonly hostname?: string

  /**
   * Bound port
   */
  readonly port?: number

  /**
   * Stops the server
   */
  stop(closeActiveConnections?: boolean): void

  /**
   * Publishes to all subscribers of a topic
   */
  publish(topic: string, message: Uint8Array | string): number

  /**
   * Counts topic subscribers
   */
  subscriberCount(topic: string): number

  /**
   * Returns peer address for a request
   */
  requestIP(request: Request): { readonly address: string } | null

  /**
   * Upgrades an HTTP request to WebSocket
   */
  upgrade(
    request: Request,
    options: {
      readonly data: BunWebSocketSlot<T>
      readonly headers?: RuntimeHeadersInit
    },
  ): boolean
}

/**
 * Structural shape of Bun.CryptoHasher
 */
type NativeBunCryptoHasher = {
  /**
   * Feeds bytes or text into the hash
   */
  update(input: string | Uint8Array): NativeBunCryptoHasher

  /**
   * Produces a digest in the chosen encoding or target buffer
   */
  digest(encoding?: 'base64' | 'hex' | Uint8Array): string | Uint8Array
}

/**
 * Structural shape of a Bun spawned child process
 */
type NativeBunSubprocess = {
  /**
   * Process identifier
   */
  readonly pid: number

  /**
   * Exit status, or null
   */
  readonly exitCode: number | null

  /**
   * Whether the process was killed
   */
  readonly killed: boolean

  /**
   * Resolves with the exit code
   */
  readonly exited: Promise<number>

  /**
   * Sends an IPC message
   */
  send(message: unknown): void

  /**
   * Sends a signal to the child
   */
  kill(signal?: NodeJS.Signals | number): void
}

/**
 * Structural shape of the global Bun namespace
 */
type BunGlobal = {
  /**
   * Whether running on the main thread
   */
  readonly isMainThread: boolean

  /**
   * Opens a TCP or Unix listener
   */
  listen(options: Record<string, unknown>): NativeBunListener

  /**
   * Opens a TCP or Unix client socket
   */
  connect<T>(options: Record<string, unknown>): Promise<NativeBunSocket<T>>

  /**
   * Opens a UDP socket
   */
  udpSocket(options: Record<string, unknown>): Promise<NativeBunUdpSocket>

  /**
   * Starts an HTTP and WebSocket server
   */
  serve<T>(options: Record<string, unknown>): NativeBunServer<T>

  /**
   * Compresses bytes with Zstandard
   */
  zstdCompressSync(
    input: Uint8Array,
    options?: { readonly level?: number },
  ): Uint8Array

  /**
   * Compresses bytes with gzip
   */
  gzipSync(input: Uint8Array, options?: { readonly level?: number }): Uint8Array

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
     */
    xxHash32(input: string): number
  }

  /**
   * Monotonic clock in nanoseconds
   */
  nanoseconds(): number

  /**
   * Resolves after a delay in milliseconds
   */
  sleep(milliseconds: number): Promise<void>

  /**
   * Opens a lazy file handle
   */
  file(path: string): { json(): Promise<unknown> }

  /**
   * Spawns a child process
   */
  spawn(options: Record<string, unknown>): NativeBunSubprocess
}

/**
 * Shape of the lazily loaded bun:jsc module
 */
type BunJscModule = {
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
type BunModule = {
  /**
   * Native XML parser namespace
   */
  readonly XML: {
    /**
     * Parses XML text into an object tree
     */
    parse(text: string): RuntimeXmlDocument
  }
}

/**
 * Structural shape of a message event from a Bun worker
 */
type BunWorkerMessageEvent = {
  /**
   * Delivered message payload
   */
  readonly data: unknown
}

/**
 * Structural shape of an error event from a Bun worker
 */
type BunWorkerErrorEvent = {
  /**
   * Underlying thrown error, if provided
   */
  readonly error?: unknown

  /**
   * Fallback error message
   */
  readonly message: string
}

/**
 * Structural shape of a native Bun Web Worker
 */
type NativeBunWorker = {
  /**
   * Posts a message to the worker thread
   */
  postMessage(
    message: unknown,
    options?: { readonly transfer: unknown[] },
  ): void

  /**
   * Terminates the worker thread
   */
  terminate(): void

  /**
   * Registers a worker lifecycle listener
   */
  addEventListener(
    type: 'message',
    listener: (event: BunWorkerMessageEvent) => void,
  ): void
  addEventListener(
    type: 'error',
    listener: (event: BunWorkerErrorEvent) => void,
  ): void
  addEventListener(type: 'close', listener: () => void): void
}

/**
 * Constructor for a native Bun Web Worker
 */
type NativeBunWorkerConstructor = new (
  script: string | URL,
  options?: Readonly<Record<string, unknown>>,
) => NativeBunWorker

/**
 * Worker globals inside a Bun thread
 */
type BunWorkerGlobal = {
  /**
   * Posts a message to the parent thread
   */
  readonly postMessage?: (message: unknown, transfer?: unknown[]) => void

  /**
   * Subscribes to messages from the parent thread
   */
  readonly addEventListener?: (
    type: 'message',
    listener: (event: BunWorkerMessageEvent) => void,
  ) => void

  /**
   * Bun Worker constructor on globalThis
   */
  readonly Worker?: NativeBunWorkerConstructor
}

/**
 * Zero-overhead wrapper around a native Bun TCP or Unix socket
 * @class
 */
class BunSocketAdapter<T> implements RuntimeSocket<T> {
  /**
   * Caller-owned state
   */
  public data: T

  /**
   * Underlying Bun socket
   */
  private readonly raw: NativeBunSocket<BunSocketAdapter<T> | undefined>

  /**
   * @param raw native Bun socket
   */
  public constructor(raw: NativeBunSocket<BunSocketAdapter<T> | undefined>) {
    this.raw = raw
    this.data = undefined as T
  }

  /**
   * Peer IP address, or empty for Unix sockets
   */
  public get remoteAddress(): string {
    const address = this.raw.remoteAddress
    return typeof address === 'string' ? address : ''
  }

  /**
   * Peer port number
   */
  public get remotePort(): number {
    return this.raw.remotePort
  }

  /**
   * Writes bytes to the socket
   * @param bytes payload to send
   */
  public write(bytes: Uint8Array): number {
    return this.raw.write(bytes)
  }

  /**
   * Writes a byte range to the socket
   * @param bytes source array
   * @param offset starting offset
   * @param length byte count
   */
  public writeRange(bytes: Uint8Array, offset: number, length: number): number {
    return this.raw.write(bytes, offset, length)
  }

  /**
   * Half-closes the socket
   */
  public end(): void {
    this.raw.end()
  }

  /**
   * Destroys the socket immediately
   */
  public terminate(): void {
    this.raw.terminate()
  }

  /**
   * Pauses inbound data delivery
   */
  public pause(): void {
    this.raw.pause()
  }

  /**
   * Resumes inbound data delivery
   */
  public resume(): void {
    this.raw.resume()
  }

  /**
   * Toggles Nagle's algorithm
   * @param enabled true to disable coalescing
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
   * Sets inactivity timeout in seconds
   * @param seconds idle timeout
   */
  public timeout(seconds: number): void {
    this.raw.timeout(seconds)
  }
}

/**
 * Wrapper around a native Bun UDP socket
 * @class
 */
class BunUdpSocketAdapter implements RuntimeUdpSocket {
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

/**
 * Buffered datagram received before the UDP adapter finished setup
 */
type PendingBunUdpDatagram = {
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
 * Wrapper around a native Bun ServerWebSocket
 * @class
 */
class BunWebSocketAdapter<T> implements RuntimeWebSocket<T> {
  /**
   * Caller-owned state attached at upgrade
   */
  public data: T

  /**
   * Underlying Bun ServerWebSocket
   */
  private readonly raw: NativeBunServerWebSocket<T>

  /**
   * @param raw native Bun WebSocket
   * @param data caller-owned state
   */
  public constructor(raw: NativeBunServerWebSocket<T>, data: T) {
    this.raw = raw
    this.data = data
  }

  /**
   * Peer IP address
   */
  public get remoteAddress(): string {
    return this.raw.remoteAddress
  }

  /**
   * RFC 6455 ready state
   */
  public get readyState(): number {
    return this.raw.readyState
  }

  /**
   * Sends a binary message
   * @param bytes payload bytes
   */
  public sendBinary(bytes: Uint8Array): number {
    return this.raw.sendBinary(bytes)
  }

  /**
   * Sends a text message
   * @param text payload text
   */
  public sendText(text: string): number {
    return this.raw.sendText(text)
  }

  /**
   * Sends a ping frame
   * @param bytes optional ping payload
   */
  public ping(bytes?: Uint8Array): number {
    return this.raw.ping(bytes)
  }

  /**
   * Sends a pong frame
   * @param bytes optional pong payload
   */
  public pong(bytes?: Uint8Array): number {
    return this.raw.pong(bytes)
  }

  /**
   * Starts a graceful close handshake
   * @param code close status code
   * @param reason close reason
   */
  public close(code?: number, reason?: string): void {
    this.raw.close(code, reason)
  }

  /**
   * Terminates the socket immediately
   */
  public terminate(): void {
    this.raw.terminate()
  }

  /**
   * Batches writes inside callback
   * @param callback batched write work
   */
  public cork(callback: () => void): void {
    this.raw.cork(callback)
  }

  /**
   * Subscribes to a pub-sub topic
   * @param topic topic name
   */
  public subscribe(topic: string): boolean {
    if (this.raw.isSubscribed(topic)) return false

    this.raw.subscribe(topic)
    return true
  }

  /**
   * Unsubscribes from a pub-sub topic
   * @param topic topic name
   */
  public unsubscribe(topic: string): boolean {
    if (!this.raw.isSubscribed(topic)) return false

    this.raw.unsubscribe(topic)
    return true
  }

  /**
   * Queued outbound bytes
   */
  public getBufferedAmount(): number {
    return this.raw.getBufferedAmount()
  }

  /**
   * Publishes a message to other topic subscribers
   * @param topic topic name
   * @param message payload to publish
   */
  public publish(topic: string, message: Uint8Array | string): number {
    return this.raw.publish(topic, message)
  }

  /**
   * Pauses incoming frames
   */
  public pause(): void {
    this.raw.pause()
  }

  /**
   * Resumes incoming frames
   */
  public resume(): void {
    this.raw.resume()
  }
}

/**
 * Wrapper around a native Bun WebSocket server
 * @class
 */
class BunWebSocketServerAdapter<T> implements RuntimeWebSocketServer<T> {
  /**
   * Underlying Bun server
   */
  private readonly raw: NativeBunServer<T>

  /**
   * Fallback hostname if Bun omits it
   */
  private readonly fallbackHostname: string

  /**
   * Fallback port if Bun omits it
   */
  private readonly fallbackPort: number

  /**
   * @param raw native Bun server
   * @param fallbackHostname requested interface
   * @param fallbackPort requested port
   */
  public constructor(
    raw: NativeBunServer<T>,
    fallbackHostname: string,
    fallbackPort: number,
  ) {
    this.raw = raw
    this.fallbackHostname = fallbackHostname
    this.fallbackPort = fallbackPort
  }

  /**
   * Bound interface
   */
  public get hostname(): string {
    return this.raw.hostname ?? this.fallbackHostname
  }

  /**
   * Bound port number
   */
  public get port(): number {
    return this.raw.port ?? this.fallbackPort
  }

  /**
   * Stops the server
   * @param closeActiveConnections drop active connections as well
   */
  public stop(closeActiveConnections?: boolean): void {
    this.raw.stop(closeActiveConnections)
  }

  /**
   * Publishes a message to all topic subscribers
   * @param topic topic name
   * @param message payload to publish
   */
  public publish(topic: string, message: Uint8Array | string): number {
    return this.raw.publish(topic, message)
  }

  /**
   * Returns subscriber count for a topic
   * @param topic topic name
   */
  public subscriberCount(topic: string): number {
    return this.raw.subscriberCount(topic)
  }

  /**
   * Returns peer IP for a request, or null
   * @param request incoming request
   */
  public requestIP(request: Request): { readonly address: string } | null {
    return this.raw.requestIP(request)
  }

  /**
   * Upgrades an HTTP request to a WebSocket
   * @param request incoming request
   * @param options upgrade state and optional headers
   */
  public upgrade(
    request: Request,
    options: RuntimeWebSocketUpgradeOptions<T>,
  ): boolean {
    const slot: BunWebSocketSlot<T> = {
      state: options.data,
      adapter: null,
    }
    return this.raw.upgrade(request, {
      /**
       * Wrapped socket state
       */
      data: slot,
      ...(options.headers === undefined ? {} : { headers: options.headers }),
    })
  }
}

/**
 * Wrapper around a Bun spawned child process
 * @class
 */
class BunProcessAdapter implements RuntimeProcess {
  /**
   * Native Bun subprocess handle
   */
  private readonly raw: NativeBunSubprocess

  /**
   * @param raw native subprocess
   */
  public constructor(raw: NativeBunSubprocess) {
    this.raw = raw
  }

  /**
   * Process identifier
   */
  public get pid(): number {
    return this.raw.pid
  }

  /**
   * Exit status, or null
   */
  public get exitCode(): number | null {
    return this.raw.exitCode
  }

  /**
   * Whether the process was killed
   */
  public get killed(): boolean {
    return this.raw.killed
  }

  /**
   * Resolves with the exit code
   */
  public get exited(): Promise<number> {
    return this.raw.exited
  }

  /**
   * Sends an IPC message to the child
   * @param message payload to send
   */
  public send(message: unknown): void {
    this.raw.send(message)
  }

  /**
   * Sends a signal to the child
   * @param signal signal name or number
   */
  public kill(signal?: NodeJS.Signals | number): void {
    this.raw.kill(signal)
  }
}

/**
 * Wrapper around a Bun Web Worker thread
 * @class
 */
class BunThreadAdapter implements RuntimeThread {
  /**
   * Native Bun Worker instance
   */
  private readonly raw: NativeBunWorker

  /**
   * @param raw native Bun Worker
   */
  public constructor(raw: NativeBunWorker) {
    this.raw = raw
  }

  /**
   * Posts a message to the worker thread
   * @param message payload to deliver
   * @param transfer optional transferable objects
   */
  public postMessage(message: unknown, transfer?: readonly unknown[]): void {
    if (transfer === undefined) {
      this.raw.postMessage(message)
      return
    }

    this.raw.postMessage(message, {
      /**
       * Ownership transfers
       */
      transfer: [...transfer],
    })
  }

  /**
   * Terminates the worker thread
   */
  public terminate(): void {
    this.raw.terminate()
  }

  /**
   * Registers a message listener
   * @param listener receives posted messages
   */
  public onMessage(listener: (message: unknown) => void): void {
    this.raw.addEventListener(
      'message',
      (event: BunWorkerMessageEvent): void => {
        listener(event.data)
      },
    )
  }

  /**
   * Registers an error listener
   * @param listener receives uncaught errors
   */
  public onError(listener: (error: unknown) => void): void {
    this.raw.addEventListener('error', (event: BunWorkerErrorEvent): void => {
      const error: unknown = event.error ?? new Error(event.message)
      listener(error)
    })
  }

  /**
   * Registers a close listener
   * @param listener called once the worker closes
   */
  public onClose(listener: () => void): void {
    this.raw.addEventListener('close', (): void => {
      listener()
    })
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
   * Creates a Bun runtime adapter
   */
  public constructor() {
    this.name = 'bun'
    this.bytes = RuntimeBytesHelper.shared
    this.bun = BunRuntime.native()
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
    const socket = BunRuntime.socketHandler<T>(options.socket)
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
  public async connect<T = unknown>(
    options: RuntimeConnectOptions<T>,
  ): Promise<RuntimeSocket<T>> {
    const socket = BunRuntime.socketHandler<T>(options.socket)
    const tls: RuntimeTlsOptions | undefined = options.tls

    const raw =
      'unix' in options
        ? await this.bun.connect<BunSocketAdapter<T> | undefined>({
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
        : await this.bun.connect<BunSocketAdapter<T> | undefined>({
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

    return BunRuntime.ensureSocketAdapter<T>(raw)
  }

  /**
   * Opens a bound or connected UDP socket via Bun.udpSocket
   * @param options bind settings, optional peer and callbacks
   */
  public async udpSocket(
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
          bytes: bytes.slice(),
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

    const raw = await this.bun.udpSocket({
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
   * Starts a native WebSocket server via Bun.serve
   * @param options bind address, fetch gate and WebSocket callbacks
   */
  public serveWebSocket<T = unknown>(
    options: RuntimeServeWebSocketOptions<T>,
  ): Promise<RuntimeWebSocketServer<T>> {
    const hostname = options.hostname ?? '0.0.0.0'
    const handler = options.websocket
    const onOpen = handler.open
    const onMessage = handler.message
    const onPing = handler.ping
    const onPong = handler.pong
    const onDrain = handler.drain
    const onClose = handler.close
    let serverAdapter: BunWebSocketServerAdapter<T> | null = null

    const raw = this.bun.serve<T>({
      /**
       * Bound interface
       */
      hostname,
      /**
       * Bound port
       */
      port: options.port,
      /**
       * Port sharing flag
       */
      reusePort: options.reusePort ?? false,
      ...(options.tls === undefined ? {} : { tls: options.tls }),
      /**
       * HTTP upgrade gate
       */
      fetch: (
        request: Request,
      ): Response | undefined | Promise<Response | undefined> => {
        if (serverAdapter === null) {
          return new Response(null, { status: 503 })
        }

        return options.fetch(request, serverAdapter)
      },
      /**
       * WebSocket lifecycle handlers
       */
      websocket: {
        /**
         * Maximum message length
         */
        maxPayloadLength: handler.maxPayloadLength,
        /**
         * Idle timeout in seconds
         */
        idleTimeout: handler.idleTimeout,
        /**
         * Outbound buffer ceiling
         */
        backpressureLimit: handler.backpressureLimit,
        /**
         * Drop slow readers on ceiling
         */
        closeOnBackpressureLimit: handler.closeOnBackpressureLimit,
        /**
         * Per-message deflate toggle
         */
        perMessageDeflate: handler.perMessageDeflate,
        /**
         * Automatic keep-alive pings
         */
        sendPings: handler.sendPings,
        /**
         * Socket opened
         */
        open: (socket: NativeBunServerWebSocket<T>): void => {
          const slot = socket.data
          const adapter = new BunWebSocketAdapter<T>(socket, slot.state)
          slot.adapter = adapter
          onOpen(adapter)
        },
        /**
         * Incoming text or binary message
         */
        message: (
          socket: NativeBunServerWebSocket<T>,
          message: string | Uint8Array,
        ): void => {
          const adapter = socket.data.adapter
          if (adapter !== null) onMessage(adapter, message)
        },
        ...(onPing === undefined
          ? {}
          : {
              /**
               * Incoming ping frame
               */
              ping: (
                socket: NativeBunServerWebSocket<T>,
                data: Uint8Array,
              ): void => {
                const adapter = socket.data.adapter
                if (adapter !== null) onPing(adapter, data)
              },
            }),
        ...(onPong === undefined
          ? {}
          : {
              /**
               * Incoming pong frame
               */
              pong: (
                socket: NativeBunServerWebSocket<T>,
                data: Uint8Array,
              ): void => {
                const adapter = socket.data.adapter
                if (adapter !== null) onPong(adapter, data)
              },
            }),
        ...(onDrain === undefined
          ? {}
          : {
              /**
               * Outbound buffer drained
               */
              drain: (socket: NativeBunServerWebSocket<T>): void => {
                const adapter = socket.data.adapter
                if (adapter !== null) onDrain(adapter)
              },
            }),
        /**
         * Socket closed
         */
        close: (
          socket: NativeBunServerWebSocket<T>,
          code: number,
          reason: string,
        ): void => {
          const adapter = socket.data.adapter
          if (adapter !== null) onClose(adapter, code, reason)
        },
      },
    })

    serverAdapter = new BunWebSocketServerAdapter<T>(
      raw,
      hostname,
      options.port,
    )
    return Promise.resolve<RuntimeWebSocketServer<T>>(serverAdapter)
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
   * Serializes a JavaScript value via bun:jsc
   * @param value value to serialize
   */
  public serialize(value: unknown): Uint8Array {
    const encoded = this.loadJsc().serialize(value)
    return new Uint8Array(encoded)
  }

  /**
   * Deserializes bytes via bun:jsc
   * @param bytes serialized payload
   */
  public deserialize(bytes: Uint8Array): unknown {
    return this.loadJsc().deserialize(bytes)
  }

  /**
   * Parses XML via Bun's native XML parser
   * @param text raw XML string
   */
  public parseXml(text: string): RuntimeXmlDocument {
    return this.loadBunModule().XML.parse(text)
  }

  /**
   * Spawns a child process with IPC via Bun.spawn
   * @param options script, arguments, environment and callbacks
   */
  public spawnProcess(options: RuntimeSpawnOptions): RuntimeProcess {
    const raw = this.bun.spawn({
      /**
       * Executable and script command line
       */
      cmd: [process.execPath, options.script, ...(options.argv ?? [])],
      ...(options.env === undefined ? {} : { env: options.env }),
      /**
       * No child stdin
       */
      stdin: 'ignore',
      /**
       * Forward child output
       */
      stdout: 'inherit',
      /**
       * Forward child errors
       */
      stderr: 'inherit',
      ...(options.onMessage === undefined
        ? {}
        : {
            /**
             * Receives IPC messages from the child
             */
            ipc: (message: unknown): void => {
              options.onMessage?.(message)
            },
          }),
      ...(options.onExit === undefined
        ? {}
        : {
            /**
             * Fires once the child exits
             */
            onExit: (
              _subprocess: NativeBunSubprocess,
              exitCode: number | null,
            ): void => {
              options.onExit?.(exitCode)
            },
          }),
    })
    return new BunProcessAdapter(raw)
  }

  /**
   * Spawns a Bun Worker thread
   * @param options script, arguments and environment
   */
  public spawnThread(options: RuntimeThreadOptions): RuntimeThread {
    const workerGlobal = globalThis as unknown as BunWorkerGlobal
    const WorkerConstructor = workerGlobal.Worker
    if (typeof WorkerConstructor !== 'function') {
      throw new Error('Worker threads are not available')
    }

    const workerOptions: Record<string, unknown> = {}
    if (options.env !== undefined) workerOptions['env'] = options.env
    if (options.argv !== undefined) workerOptions['argv'] = [...options.argv]

    const raw = new WorkerConstructor(options.script, workerOptions)
    return new BunThreadAdapter(raw)
  }

  /**
   * Parent channel inside a Bun worker, or null
   */
  public workerChannel(): RuntimeWorkerChannel | null {
    if (this.bun.isMainThread) return null

    const workerGlobal = globalThis as unknown as BunWorkerGlobal
    const send = workerGlobal.postMessage
    const listen = workerGlobal.addEventListener
    if (typeof send !== 'function' || typeof listen !== 'function') return null

    return {
      postMessage: (message: unknown, transfer?: readonly unknown[]): void => {
        if (transfer === undefined) {
          send(message)
          return
        }

        send(message, [...transfer])
      },
      onMessage: (listener: (message: unknown) => void): void => {
        listen('message', (event: BunWorkerMessageEvent): void => {
          listener(event.data)
        })
      },
    }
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
   * Builds a Bun socket handler backed by cached adapters
   * @param handler caller callbacks
   */
  private static socketHandler<T>(
    handler: RuntimeSocketHandler<T>,
  ): NativeBunSocketHandler<BunSocketAdapter<T> | undefined> {
    const onOpen = handler.open
    const onData = handler.data
    const onDrain = handler.drain
    const onError = handler.error
    const onConnectError = handler.connectError
    const onTimeout = handler.timeout
    const onClose = handler.close
    const onHandshake = handler.handshake

    return {
      /**
       * Plain Uint8Array chunks
       */
      binaryType: 'uint8array',
      ...(onOpen === undefined
        ? {}
        : {
            /**
             * Wraps the native socket once on open
             */
            open: (
              raw: NativeBunSocket<BunSocketAdapter<T> | undefined>,
            ): void => {
              onOpen(BunRuntime.ensureSocketAdapter<T>(raw))
            },
          }),
      ...(onData !== undefined
        ? {
            /**
             * Forwards incoming bytes using the cached adapter
             */
            data: (
              raw: NativeBunSocket<BunSocketAdapter<T> | undefined>,
              bytes: Uint8Array,
            ): void => {
              onData(BunRuntime.ensureSocketAdapter<T>(raw), bytes)
            },
          }
        : onDrain === undefined
          ? {
              /**
               * Satisfies Bun requirement for at least one data or drain handler
               */
              data: (): void => {
                return
              },
            }
          : {}),
      ...(onDrain === undefined
        ? {}
        : {
            /**
             * Forwards drain notifications
             */
            drain: (
              raw: NativeBunSocket<BunSocketAdapter<T> | undefined>,
            ): void => {
              onDrain(BunRuntime.ensureSocketAdapter<T>(raw))
            },
          }),
      ...(onError === undefined
        ? {}
        : {
            /**
             * Forwards socket errors
             */
            error: (
              raw: NativeBunSocket<BunSocketAdapter<T> | undefined>,
              error: Error,
            ): void => {
              onError(BunRuntime.ensureSocketAdapter<T>(raw), error)
            },
          }),
      ...(onConnectError === undefined
        ? {}
        : {
            /**
             * Forwards outbound connection failures
             */
            connectError: (
              raw: NativeBunSocket<BunSocketAdapter<T> | undefined>,
              error: Error,
            ): void => {
              onConnectError(BunRuntime.ensureSocketAdapter<T>(raw), error)
            },
          }),
      ...(onTimeout === undefined
        ? {}
        : {
            /**
             * Forwards inactivity timeouts
             */
            timeout: (
              raw: NativeBunSocket<BunSocketAdapter<T> | undefined>,
            ): void => {
              onTimeout(BunRuntime.ensureSocketAdapter<T>(raw))
            },
          }),
      ...(onClose === undefined
        ? {}
        : {
            /**
             * Forwards close notifications
             */
            close: (
              raw: NativeBunSocket<BunSocketAdapter<T> | undefined>,
              error?: Error,
            ): void => {
              onClose(BunRuntime.ensureSocketAdapter<T>(raw), error)
            },
          }),
      ...(onHandshake === undefined
        ? {}
        : {
            /**
             * Forwards TLS handshake completion
             */
            handshake: (
              raw: NativeBunSocket<BunSocketAdapter<T> | undefined>,
              success: boolean,
              authorizationError: Error | null,
            ): void => {
              onHandshake(
                BunRuntime.ensureSocketAdapter<T>(raw),
                success,
                authorizationError,
              )
            },
          }),
    }
  }

  /**
   * Returns or creates the cached adapter for a Bun socket
   * @param raw native Bun socket
   */
  private static ensureSocketAdapter<T>(
    raw: NativeBunSocket<BunSocketAdapter<T> | undefined>,
  ): BunSocketAdapter<T> {
    const existing = raw.data
    if (existing !== undefined) return existing

    const created = new BunSocketAdapter<T>(raw)
    raw.data = created
    return created
  }

  /**
   * Returns the global Bun namespace or throws on non-Bun runtimes
   */
  private static native(): BunGlobal {
    const bun = (globalThis as unknown as { readonly Bun?: BunGlobal }).Bun
    if (bun === undefined) {
      throw new Error('Bun runtime is unavailable')
    }

    return bun
  }
}
