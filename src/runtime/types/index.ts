/**
 * Handle returned by setTimeout across runtimes
 */
export type RuntimeTimeout = ReturnType<typeof setTimeout>

/**
 * Acceptable certificate or key input for TLS configuration
 */
export type RuntimeTlsSource =
  | string
  | Uint8Array
  | ArrayBuffer
  | Blob
  | readonly (string | Uint8Array | ArrayBuffer | Blob)[]

/**
 * Structural TLS configuration accepted by both Bun and Node
 */
export type RuntimeTlsOptions = {
  /**
   * Private key material
   */
  readonly key?: RuntimeTlsSource | undefined

  /**
   * Public certificate chain
   */
  readonly cert?: RuntimeTlsSource | undefined

  /**
   * Trusted certificate authorities
   */
  readonly ca?: RuntimeTlsSource | undefined

  /**
   * Passphrase protecting an encrypted key
   */
  readonly passphrase?: string | undefined

  /**
   * Whether peer certificates are checked
   */
  readonly rejectUnauthorized?: boolean | undefined

  /**
   * Whether the server asks clients for a certificate
   */
  readonly requestCert?: boolean | undefined

  /**
   * Expected TLS server name for SNI and verification
   */
  readonly serverName?: string | undefined

  /**
   * Allowed cipher suite list
   */
  readonly ciphers?: string | undefined

  /**
   * Minimum TLS protocol version
   */
  readonly minVersion?: string | undefined

  /**
   * Maximum TLS protocol version
   */
  readonly maxVersion?: string | undefined

  /**
   * Path to Diffie-Hellman parameters
   */
  readonly dhParamsFile?: string | undefined

  /**
   * Advertised ALPN protocol names
   */
  readonly alpnProtocols?: readonly string[] | Uint8Array | undefined

  /**
   * Extra runtime-specific TLS settings
   */
  readonly [key: string]: unknown
}

/**
 * Connected stream socket exposed by a runtime adapter
 */
export type RuntimeSocket<T = unknown> = {
  /**
   * Caller-owned state carried on the socket
   */
  data: T

  /**
   * Peer IP address, or empty for Unix sockets
   */
  readonly remoteAddress: string

  /**
   * Peer port number, or 0 for Unix sockets
   */
  readonly remotePort: number

  /**
   * Writes bytes to the socket, or -1 if closed
   * @param bytes payload to send
   */
  write(bytes: Uint8Array): number

  /**
   * Writes a slice of an array to the socket
   * @param bytes source array
   * @param offset starting byte index
   * @param length byte count to write
   */
  writeRange(bytes: Uint8Array, offset: number, length: number): number

  /**
   * Half-closes the writable side of the socket
   */
  end(): void

  /**
   * Abruptly destroys the socket
   */
  terminate(): void

  /**
   * Pauses inbound data delivery
   */
  pause(): void

  /**
   * Resumes inbound data delivery
   */
  resume(): void

  /**
   * Toggles Nagle's algorithm on TCP sockets
   * @param enabled true to send writes immediately
   */
  setNoDelay(enabled: boolean): void

  /**
   * Toggles TCP keep-alive probes
   * @param enabled true to enable probes
   */
  setKeepAlive(enabled: boolean): void

  /**
   * Sets the socket inactivity timeout in seconds
   * @param seconds idle limit, 0 to disable
   */
  timeout(seconds: number): void
}

/**
 * Lifecycle callbacks for a runtime stream socket
 */
export type RuntimeSocketHandler<T = unknown> = {
  /**
   * Fires after a socket opens
   * @param socket newly opened socket
   */
  readonly open?: ((socket: RuntimeSocket<T>) => void) | undefined

  /**
   * Fires with each inbound chunk
   * @param socket receiving socket
   * @param bytes incoming payload
   */
  readonly data?:
    ((socket: RuntimeSocket<T>, bytes: Uint8Array) => void) | undefined

  /**
   * Fires after write pressure clears
   * @param socket writable socket
   */
  readonly drain?: ((socket: RuntimeSocket<T>) => void) | undefined

  /**
   * Fires on a socket error
   * @param socket affected socket
   * @param error failure raised by the transport
   */
  readonly error?:
    ((socket: RuntimeSocket<T>, error: Error) => void) | undefined

  /**
   * Fires if an outbound connection fails before opening
   * @param socket failed socket
   * @param error connection error
   */
  readonly connectError?:
    ((socket: RuntimeSocket<T>, error: Error) => void) | undefined

  /**
   * Fires after the socket stays idle past its timeout
   * @param socket timed out socket
   */
  readonly timeout?: ((socket: RuntimeSocket<T>) => void) | undefined

  /**
   * Fires after the socket closes
   * @param socket closed socket
   * @param error closing error, or undefined
   */
  readonly close?:
    ((socket: RuntimeSocket<T>, error?: Error) => void) | undefined

  /**
   * Fires after a TLS handshake finishes
   * @param socket handshaking socket
   * @param success true if the handshake succeeded
   * @param authorizationError certificate error, or null
   */
  readonly handshake?:
    | ((
        socket: RuntimeSocket<T>,
        success: boolean,
        authorizationError: Error | null,
      ) => void)
    | undefined
}

/**
 * Options for opening a TCP or Unix stream listener
 */
export type RuntimeListenOptions<T = unknown> =
  | {
      /**
       * Interface to bind
       */
      readonly hostname?: string | undefined

      /**
       * Port to bind, 0 for an ephemeral port
       */
      readonly port: number

      /**
       * Whether multiple listeners may share the port
       */
      readonly reusePort?: boolean | undefined

      /**
       * TLS settings for secure listeners
       */
      readonly tls?: RuntimeTlsOptions | undefined

      /**
       * Callbacks for every accepted socket
       */
      readonly socket: RuntimeSocketHandler<T>
    }
  | {
      /**
       * Unix domain socket path
       */
      readonly unix: string

      /**
       * TLS settings for secure listeners
       */
      readonly tls?: RuntimeTlsOptions | undefined

      /**
       * Callbacks for every accepted socket
       */
      readonly socket: RuntimeSocketHandler<T>
    }

/**
 * Options for dialling a TCP or Unix stream endpoint
 */
export type RuntimeConnectOptions<T = unknown> =
  | {
      /**
       * Target host or IP address
       */
      readonly hostname: string

      /**
       * Target port number
       */
      readonly port: number

      /**
       * TLS settings for secure connections
       */
      readonly tls?: RuntimeTlsOptions | undefined

      /**
       * Callbacks for the connected socket
       */
      readonly socket: RuntimeSocketHandler<T>
    }
  | {
      /**
       * Target Unix domain socket path
       */
      readonly unix: string

      /**
       * TLS settings for secure connections
       */
      readonly tls?: RuntimeTlsOptions | undefined

      /**
       * Callbacks for the connected socket
       */
      readonly socket: RuntimeSocketHandler<T>
    }

/**
 * Active stream server handle returned by listen
 */
export type RuntimeListener = {
  /**
   * Bound interface or socket path
   */
  readonly hostname: string

  /**
   * Bound port number, or 0 for Unix sockets
   */
  readonly port: number

  /**
   * Stops accepting connections
   * @param closeActiveConnections drop open sockets as well
   */
  stop(closeActiveConnections?: boolean): void

  /**
   * Swaps TLS credentials in place
   * @param tls replacement certificates
   */
  readonly reloadTls?: ((tls: RuntimeTlsOptions) => void) | undefined
}

/**
 * Remote peer bound to a connected UDP socket
 */
export type RuntimeUdpRemoteAddress = {
  /**
   * Peer IP address
   */
  readonly address: string

  /**
   * Peer port number
   */
  readonly port: number
}

/**
 * Which kernel buffer of a UDP socket to adjust
 */
export type RuntimeUdpBufferKind = 'receive' | 'send'

/**
 * Actual kernel buffer size granted by the operating system
 */
export type RuntimeUdpBufferResize = {
  /**
   * Granted buffer size in bytes
   */
  readonly applied: number
}

/**
 * Callbacks for an open UDP socket
 */
export type RuntimeUdpHandler = {
  /**
   * Fires for each received datagram
   * @param socket receiving socket
   * @param bytes datagram payload
   * @param port sender port
   * @param address sender IP address
   */
  readonly data?:
    | ((
        socket: RuntimeUdpSocket,
        bytes: Uint8Array,
        port: number,
        address: string,
      ) => void)
    | undefined

  /**
   * Fires after outbound UDP queue pressure clears
   * @param socket writable socket
   */
  readonly drain?: ((socket: RuntimeUdpSocket) => void) | undefined

  /**
   * Fires on a UDP socket error
   * @param socket affected socket
   * @param error transport error
   */
  readonly error?:
    ((socket: RuntimeUdpSocket, error: Error) => void) | undefined
}

/**
 * Options for opening a bound or connected UDP socket
 */
export type RuntimeUdpOptions = {
  /**
   * Local interface to bind
   */
  readonly hostname?: string | undefined

  /**
   * Local port to bind, 0 for any free port
   */
  readonly port?: number | undefined

  /**
   * Optional peer to connect the socket to
   */
  readonly connect?:
    | {
        /**
         * Peer host or IP address
         */
        readonly hostname: string

        /**
         * Peer port number
         */
        readonly port: number
      }
    | undefined

  /**
   * Event callbacks for the socket
   */
  readonly socket: RuntimeUdpHandler

  /**
   * Requested kernel receive buffer size in bytes
   */
  readonly receiveBufferSize?: number | undefined

  /**
   * Requested kernel send buffer size in bytes
   */
  readonly sendBufferSize?: number | undefined
}

/**
 * Open UDP socket exposed by a runtime adapter
 */
export type RuntimeUdpSocket = {
  /**
   * Bound local address
   */
  readonly hostname: string

  /**
   * Bound local port
   */
  readonly port: number

  /**
   * Whether the socket has been closed
   */
  readonly closed: boolean

  /**
   * Connected peer address, or null
   */
  readonly remoteAddress: RuntimeUdpRemoteAddress | null

  /**
   * Sends one datagram, returning false on backpressure
   * @param bytes datagram payload
   * @param port recipient port for unconnected sockets
   * @param hostname recipient host for unconnected sockets
   */
  send(bytes: Uint8Array, port?: number, hostname?: string): boolean

  /**
   * Sends a batch of datagrams
   * @param packets payloads or target triples
   */
  sendMany(packets: readonly (Uint8Array | number | string)[]): number

  /**
   * Closes the UDP socket
   */
  close(): void

  /**
   * Toggles UDP broadcast delivery
   * @param enabled true to allow broadcast sends
   */
  setBroadcast(enabled: boolean): void

  /**
   * Sets the IP time-to-live hop limit
   * @param ttl hop count between 1 and 255
   */
  setTTL(ttl: number): void

  /**
   * Joins a multicast group
   * @param group multicast group address
   * @param interfaceAddress local interface address
   */
  addMembership(group: string, interfaceAddress?: string): boolean

  /**
   * Leaves a multicast group
   * @param group multicast group address
   * @param interfaceAddress local interface address
   */
  dropMembership(group: string, interfaceAddress?: string): boolean

  /**
   * Resizes a kernel socket buffer, or null
   * @param kind receive or send buffer
   * @param size requested bytes
   */
  resizeBuffer(
    kind: RuntimeUdpBufferKind,
    size: number,
  ): RuntimeUdpBufferResize | null
}

/**
 * Server-side WebSocket connection
 */
export type RuntimeWebSocket<T = unknown> = {
  /**
   * State attached during upgrade
   */
  data: T

  /**
   * Peer IP address
   */
  readonly remoteAddress: string

  /**
   * Connection ready state
   */
  readonly readyState: number

  /**
   * Sends a binary WebSocket message
   * @param bytes payload bytes
   */
  sendBinary(bytes: Uint8Array): number

  /**
   * Sends a UTF-8 text WebSocket message
   * @param text message text
   */
  sendText(text: string): number

  /**
   * Sends a ping control frame
   * @param bytes optional ping payload
   */
  ping(bytes?: Uint8Array): number

  /**
   * Sends a pong control frame
   * @param bytes optional pong payload
   */
  pong(bytes?: Uint8Array): number

  /**
   * Starts a graceful WebSocket close handshake
   * @param code RFC 6455 close status code
   * @param reason UTF-8 close reason
   */
  close(code?: number, reason?: string): void

  /**
   * Drops the underlying transport immediately
   */
  terminate(): void

  /**
   * Batches writes issued inside the callback
   * @param callback work whose writes should coalesce
   */
  cork(callback: () => void): void

  /**
   * Subscribes this socket to a pub-sub topic
   * @param topic topic name
   */
  subscribe(topic: string): boolean

  /**
   * Unsubscribes this socket from a pub-sub topic
   * @param topic topic name
   */
  unsubscribe(topic: string): boolean

  /**
   * Queued outbound bytes not yet flushed to the kernel
   */
  getBufferedAmount(): number

  /**
   * Publishes a message to every other subscriber of a topic
   * @param topic topic name
   * @param message binary or text payload
   */
  publish(topic: string, message: Uint8Array | string): number

  /**
   * Pauses reading frames from the peer
   */
  pause(): void

  /**
   * Resumes reading frames from the peer
   */
  resume(): void
}

/**
 * Structural header initialiser accepted by Web Fetch Headers
 */
export type RuntimeHeadersInit =
  | Headers
  | readonly (readonly [string, string])[]
  | Readonly<Record<string, string>>

/**
 * Options passed to server.upgrade during an HTTP request
 */
export type RuntimeWebSocketUpgradeOptions<T = unknown> = {
  /**
   * State attached to the upgraded WebSocket
   */
  readonly data: T

  /**
   * Additional headers for the 101 Switching Protocols reply
   */
  readonly headers?: RuntimeHeadersInit | undefined
}

/**
 * WebSocket-capable HTTP server returned by serveWebSocket
 */
export type RuntimeWebSocketServer<T = unknown> = {
  /**
   * Bound interface
   */
  readonly hostname: string

  /**
   * Bound port number
   */
  readonly port: number

  /**
   * Stops accepting requests
   * @param closeActiveConnections drop open sockets as well
   */
  stop(closeActiveConnections?: boolean): void

  /**
   * Publishes a message to all topic subscribers
   * @param topic topic name
   * @param message binary or text payload
   */
  publish(topic: string, message: Uint8Array | string): number

  /**
   * Subscribers on a topic
   * @param topic topic name
   */
  subscriberCount(topic: string): number

  /**
   * Peer IP for an incoming request, or null
   * @param request incoming request
   */
  requestIP(request: Request): { readonly address: string } | null

  /**
   * Upgrades an HTTP request to a WebSocket
   * @param request incoming request
   * @param options state and extra headers
   */
  upgrade(request: Request, options: RuntimeWebSocketUpgradeOptions<T>): boolean

  /**
   * Swaps TLS credentials in place
   * @param tls replacement certificates
   */
  readonly reloadTls?: ((tls: RuntimeTlsOptions) => void) | undefined
}

/**
 * WebSocket lifecycle callbacks and protocol limits
 */
export type RuntimeWebSocketHandler<T = unknown> = {
  /**
   * Largest message payload accepted in bytes
   */
  readonly maxPayloadLength: number

  /**
   * Seconds of inactivity before closing an idle socket
   */
  readonly idleTimeout: number

  /**
   * Outbound buffer ceiling in bytes
   */
  readonly backpressureLimit: number

  /**
   * Whether to drop sockets that exceed backpressureLimit
   */
  readonly closeOnBackpressureLimit: boolean

  /**
   * Whether permessage-deflate compression is negotiated
   */
  readonly perMessageDeflate: boolean

  /**
   * Whether keep-alive pings are sent automatically
   */
  readonly sendPings: boolean

  /**
   * Fires once the upgrade completes
   * @param socket newly opened WebSocket
   */
  readonly open: (socket: RuntimeWebSocket<T>) => void

  /**
   * Fires for each text or binary message
   * @param socket receiving WebSocket
   * @param message decoded text or binary bytes
   */
  readonly message: (
    socket: RuntimeWebSocket<T>,
    message: string | Uint8Array,
  ) => void

  /**
   * Fires for each incoming ping frame
   * @param socket receiving WebSocket
   * @param data ping payload
   */
  readonly ping?:
    ((socket: RuntimeWebSocket<T>, data: Uint8Array) => void) | undefined

  /**
   * Fires for each incoming pong frame
   * @param socket receiving WebSocket
   * @param data pong payload
   */
  readonly pong?:
    ((socket: RuntimeWebSocket<T>, data: Uint8Array) => void) | undefined

  /**
   * Fires after write backpressure eases
   * @param socket writable WebSocket
   */
  readonly drain?: ((socket: RuntimeWebSocket<T>) => void) | undefined

  /**
   * Fires after the WebSocket closes
   * @param socket closed WebSocket
   * @param code RFC 6455 close code
   * @param reason close reason text
   */
  readonly close: (
    socket: RuntimeWebSocket<T>,
    code: number,
    reason: string,
  ) => void
}

/**
 * Options for starting a WebSocket HTTP server
 */
export type RuntimeServeWebSocketOptions<T = unknown> = {
  /**
   * Interface to bind
   */
  readonly hostname?: string | undefined

  /**
   * Port to bind, 0 for any free port
   */
  readonly port: number

  /**
   * Whether multiple servers may share the port
   */
  readonly reusePort?: boolean | undefined

  /**
   * TLS configuration for wss
   */
  readonly tls?: RuntimeTlsOptions | undefined

  /**
   * Handles incoming HTTP requests
   * @param request incoming request
   * @param server owning server
   */
  readonly fetch: (
    request: Request,
    server: RuntimeWebSocketServer<T>,
  ) => Response | undefined | Promise<Response | undefined>

  /**
   * WebSocket protocol settings and lifecycle callbacks
   */
  readonly websocket: RuntimeWebSocketHandler<T>
}

/**
 * Byte encoding, decoding and copying helpers
 */
export type RuntimeBytes = {
  /**
   * Decodes a UTF-8 range from a byte array
   * @param bytes source array
   * @param start starting offset
   * @param end exclusive ending offset
   */
  utf8Slice(bytes: Uint8Array, start: number, end: number): string

  /**
   * Encodes UTF-8 into a byte array
   * @param target destination array
   * @param text string to encode
   * @param offset starting offset
   * @param length byte cap
   */
  utf8Write(
    target: Uint8Array,
    text: string,
    offset: number,
    length: number,
  ): number

  /**
   * Decodes a Latin-1 range from a byte array
   * @param bytes source array
   * @param start starting offset
   * @param end exclusive ending offset
   */
  latin1Slice(bytes: Uint8Array, start: number, end: number): string

  /**
   * Copies a byte range from one array into another
   * @param source array to read from
   * @param target array to write into
   * @param targetStart destination offset
   * @param sourceStart source starting offset
   * @param sourceEnd source exclusive ending offset
   */
  copyRange(
    source: Uint8Array,
    target: Uint8Array,
    targetStart: number,
    sourceStart: number,
    sourceEnd: number,
  ): number

  /**
   * Encodes bytes as standard base64
   * @param bytes raw bytes
   */
  toBase64(bytes: Uint8Array): string

  /**
   * Decodes strict standard base64 into bytes
   * @param text base64 string
   */
  fromBase64(text: string): Uint8Array
}

/**
 * Value stored under an XML element or attribute
 */
export type RuntimeXmlValue =
  string | RuntimeXmlElement | readonly RuntimeXmlValue[]

/**
 * Parsed XML element
 */
export type RuntimeXmlElement = {
  /**
   * Attributes, text and child elements
   */
  readonly [key: string]: RuntimeXmlValue
}

/**
 * Parsed XML document keyed by its root tag name
 */
export type RuntimeXmlDocument = Readonly<Record<string, RuntimeXmlValue>>

/**
 * Spawned child process handle with IPC support
 */
export type RuntimeProcess = {
  /**
   * Operating system process identifier
   */
  readonly pid: number

  /**
   * Exit status once terminated, or null
   */
  readonly exitCode: number | null

  /**
   * Whether the process was killed
   */
  readonly killed: boolean

  /**
   * Resolves with the exit code once the process stops
   */
  readonly exited: Promise<number>

  /**
   * Sends a structured IPC message to the child
   * @param message payload to send
   */
  send(message: unknown): void

  /**
   * Signals the child process to stop
   * @param signal signal name or number
   */
  kill(signal?: NodeJS.Signals | number): void
}

/**
 * Options for spawning a worker child process
 */
export type RuntimeSpawnOptions = {
  /**
   * Script entry path to execute
   */
  readonly script: string

  /**
   * Extra command-line arguments
   */
  readonly argv?: readonly string[] | undefined

  /**
   * Environment variables for the child process
   */
  readonly env?: Readonly<Record<string, string | undefined>> | undefined

  /**
   * Receives IPC messages sent by the child
   * @param message incoming IPC payload
   */
  readonly onMessage?: ((message: unknown) => void) | undefined

  /**
   * Fires after the child exits
   * @param exitCode exit status, or null
   */
  readonly onExit?: ((exitCode: number | null) => void) | undefined
}

/**
 * Handle to a spawned worker thread
 */
export type RuntimeThread = {
  /**
   * Posts a structured message to the thread
   * @param message payload to deliver
   * @param transfer optional transferable objects
   */
  postMessage(message: unknown, transfer?: readonly unknown[]): void

  /**
   * Stops the worker thread
   */
  terminate(): Promise<void> | void

  /**
   * Registers a listener for messages from the thread
   * @param listener receives each posted message
   */
  onMessage(listener: (message: unknown) => void): void

  /**
   * Registers a listener for uncaught thread errors
   * @param listener receives the error
   */
  onError(listener: (error: unknown) => void): void

  /**
   * Registers a listener for thread exit
   * @param listener called once the thread closes
   */
  onClose(listener: () => void): void
}

/**
 * Options for spawning a worker thread
 */
export type RuntimeThreadOptions = {
  /**
   * Script entry path to run in the thread
   */
  readonly script: string

  /**
   * Extra arguments exposed to the thread
   */
  readonly argv?: readonly string[] | undefined

  /**
   * Environment variables passed into the thread
   */
  readonly env?: Readonly<Record<string, string>> | undefined
}

/**
 * Message channel available inside a worker thread
 */
export type RuntimeWorkerChannel = {
  /**
   * Posts a message back to the parent thread
   * @param message payload to send
   * @param transfer optional transferable objects
   */
  postMessage(message: unknown, transfer?: readonly unknown[]): void

  /**
   * Registers a listener for messages from the parent thread
   * @param listener receives each posted message
   */
  onMessage(listener: (message: unknown) => void): void
}

/**
 * Minimal Redis command client shape used by discovery
 */
export type RuntimeRedisClient = {
  /**
   * Runs one Redis command and resolves with its reply
   * @param command Redis command name
   * @param args command arguments
   */
  send(command: string, args: string[]): Promise<unknown>
}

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
