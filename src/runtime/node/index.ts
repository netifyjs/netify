import { createHash, createHmac } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import * as v8 from 'node:v8'
import * as zlib from 'node:zlib'

import { RuntimeBytesHelper } from '../bytes/index.ts'
import type {
  RuntimeAdapter,
  RuntimeBytes,
  RuntimeConnectOptions,
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeProcess,
  RuntimeServeWebSocketOptions,
  RuntimeSocket,
  RuntimeSpawnOptions,
  RuntimeThread,
  RuntimeThreadOptions,
  RuntimeUdpOptions,
  RuntimeUdpSocket,
  RuntimeWebSocketServer,
  RuntimeWorkerChannel,
  RuntimeXmlDocument,
  RuntimeXmlValue,
} from '../types/index.ts'
import {
  NodeProcessAdapter,
  NodeThreadAdapter,
  NodeWorkerChannel,
} from './process/index.ts'
import { NodeStreamTransport } from './socket/index.ts'
import { NodeUdpSocketAdapter } from './udp/index.ts'
import { NodeWebSocketServer } from './websocket/index.ts'

/**
 * Zstandard compression function signature on node:zlib
 */
type ZstdCompressSync = (
  input: Uint8Array,
  options?: {
    readonly params?: Readonly<Record<number, number>>
  },
) => Buffer

/**
 * Optional Zstandard bindings on node:zlib
 */
type ZlibWithZstd = {
  /**
   * Compresses bytes with Zstandard
   */
  readonly zstdCompressSync?: ZstdCompressSync

  /**
   * Numeric zlib and Zstandard constants
   */
  readonly constants: {
    /**
     * Zstandard compression level parameter identifier
     */
    readonly ZSTD_c_compressionLevel?: number
  }
}

/**
 * Mutable element counter for one XML parse pass
 */
type XmlParseState = {
  /**
   * Converted element nodes so far
   */
  nodes: number
}

/**
 * Element node emitted by @eksml/xml
 */
type EksmlNode = {
  /**
   * Element tag name
   */
  readonly tagName: string

  /**
   * Element attributes, or null
   */
  readonly attributes: Readonly<Record<string, string>> | null

  /**
   * Child elements and text segments
   */
  readonly children: readonly (EksmlNode | string)[]
}

/**
 * Shape of the @eksml/xml parser module
 */
type EksmlParserModule = {
  /**
   * Parses XML into a tree of element and text nodes
   */
  readonly parse: (
    text: string,
    options?: Readonly<Record<string, unknown>>,
  ) => readonly (EksmlNode | string)[]
}

/**
 * Node runtime backed by built-in modules
 * @class
 */
export class NodeRuntime implements RuntimeAdapter {
  /**
   * Starting monotonic timestamp in nanoseconds
   */
  private static readonly baseNanoseconds: bigint = process.hrtime.bigint()

  /**
   * Native Zstandard compressor from node:zlib, or null
   */
  private static readonly nativeZstdCompress: ZstdCompressSync | null =
    typeof (zlib as unknown as ZlibWithZstd).zstdCompressSync === 'function'
      ? ((zlib as unknown as ZlibWithZstd).zstdCompressSync ?? null)
      : null

  /**
   * Zstandard compression level parameter constant, or null
   */
  private static readonly zstdLevelParameter: number | null =
    (zlib as unknown as ZlibWithZstd).constants.ZSTD_c_compressionLevel ?? null

  /**
   * Maximum element nesting depth
   */
  private static readonly maxXmlDepth = 256

  /**
   * Maximum element node count
   */
  private static readonly maxXmlNodes = 100_000

  /**
   * Comments and CDATA sections skipped during declaration scans
   */
  private static readonly xmlNonDeclarationMarkup: RegExp =
    /<!--[\s\S]*?-->|<!\[CDATA\[[\s\S]*?\]\]>/g

  /**
   * Disallowed XML declaration tokens
   */
  private static readonly xmlForbiddenDeclaration: RegExp =
    /<!\s*(?:DOCTYPE|ENTITY)\b/i

  /**
   * Disallowed object property names
   */
  private static readonly forbiddenXmlKeys: ReadonlySet<string> =
    new Set<string>(['__proto__', 'constructor', 'prototype'])

  /**
   * Runtime identifier
   */
  public readonly name: string

  /**
   * Byte helpers
   */
  public readonly bytes: RuntimeBytes

  /**
   * TCP, Unix and TLS stream helper
   */
  private readonly stream: NodeStreamTransport

  /**
   * Lazily loaded @eksml/xml parse function, or null
   */
  private xmlParse: EksmlParserModule['parse'] | null

  /**
   * Sets up a Node runtime adapter
   */
  public constructor() {
    this.name = 'node'
    this.bytes = RuntimeBytesHelper.shared
    this.stream = new NodeStreamTransport()
    this.xmlParse = null
  }

  /**
   * Starts a TCP, Unix or TLS listener
   * @param options bind address, TLS and callbacks
   */
  public listen<T = unknown>(
    options: RuntimeListenOptions<T>,
  ): Promise<RuntimeListener> {
    return this.stream.listen<T>(options)
  }

  /**
   * Connects to a TCP, Unix or TLS peer
   * @param options peer address, TLS and callbacks
   */
  public connect<T = unknown>(
    options: RuntimeConnectOptions<T>,
  ): Promise<RuntimeSocket<T>> {
    return this.stream.connect<T>(options)
  }

  /**
   * Opens a bound or connected UDP socket via node:dgram
   * @param options bind address, optional peer and callbacks
   */
  public udpSocket(options: RuntimeUdpOptions): Promise<RuntimeUdpSocket> {
    return NodeUdpSocketAdapter.open(options)
  }

  /**
   * Starts a WebSocket-capable HTTP server
   * @param options bind settings, fetch gate and callbacks
   */
  public serveWebSocket<T = unknown>(
    options: RuntimeServeWebSocketOptions<T>,
  ): Promise<RuntimeWebSocketServer<T>> {
    return NodeWebSocketServer.start<T>(options)
  }

  /**
   * Compresses bytes with Zstandard
   * @param input raw bytes
   * @param level optional compression level
   */
  public zstdCompressSync(input: Uint8Array, level?: number): Uint8Array {
    const compress = NodeRuntime.nativeZstdCompress
    if (compress === null) {
      throw new Error('Zstandard compression requires Node 22.15 or newer')
    }

    const levelKey = NodeRuntime.zstdLevelParameter
    const compressed =
      level === undefined || levelKey === null
        ? compress(input)
        : compress(input, {
            /**
             * Zstandard compression parameters
             */
            params: { [levelKey]: level },
          })
    return new Uint8Array(
      compressed.buffer,
      compressed.byteOffset,
      compressed.byteLength,
    )
  }

  /**
   * Compresses bytes synchronously with gzip via node:zlib
   * @param input raw bytes
   * @param level optional gzip compression level
   */
  public gzipCompressSync(input: Uint8Array, level?: number): Uint8Array {
    const compressed =
      level === undefined
        ? zlib.gzipSync(input)
        : zlib.gzipSync(input, {
            /**
             * Requested gzip level
             */
            level,
          })
    return new Uint8Array(
      compressed.buffer,
      compressed.byteOffset,
      compressed.byteLength,
    )
  }

  /**
   * Computes a base64 SHA-1 digest via node:crypto
   * @param input string or bytes to hash
   */
  public sha1Base64(input: string | Uint8Array): string {
    return createHash('sha1').update(input).digest('base64')
  }

  /**
   * Computes a hex SHA-1 digest via node:crypto
   * @param input string or bytes to hash
   */
  public sha1Hex(input: string | Uint8Array): string {
    return createHash('sha1').update(input).digest('hex')
  }

  /**
   * Computes an HMAC-SHA256 digest
   * @param secret signing key
   * @param chunks ordered message parts
   */
  public hmacSha256(
    secret: string | Uint8Array,
    chunks: readonly (string | Uint8Array)[],
  ): Uint8Array {
    const hmac = createHmac('sha256', secret)
    for (const chunk of chunks) {
      hmac.update(chunk)
    }

    const digest = hmac.digest()
    return new Uint8Array(digest.buffer, digest.byteOffset, digest.byteLength)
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
    const hmac = createHmac('sha256', secret)
    for (const chunk of chunks) {
      hmac.update(chunk)
    }

    const digest = hmac.digest()
    target.set(digest, 0)
    return target.byteLength === 32 ? target : target.subarray(0, 32)
  }

  /**
   * Computes unsigned 32-bit xxHash32 in pure TypeScript
   * @param input string to hash
   */
  public xxHash32(input: string): number {
    return RuntimeBytesHelper.xxHash32(input)
  }

  /**
   * Monotonic clock in nanoseconds via process.hrtime.bigint
   */
  public nanoseconds(): number {
    return Number(process.hrtime.bigint() - NodeRuntime.baseNanoseconds)
  }

  /**
   * Resolves after the requested delay in milliseconds
   * @param milliseconds delay duration
   */
  public sleep(milliseconds: number): Promise<void> {
    return new Promise<void>((resolve: () => void): void => {
      setTimeout(resolve, milliseconds)
    })
  }

  /**
   * Reads and parses a UTF-8 JSON file via node:fs/promises
   * @param path file path
   */
  public async readJsonFile(path: string): Promise<unknown> {
    const content = await readFile(path, 'utf8')
    return JSON.parse(content) as unknown
  }

  /**
   * Serializes a JavaScript value via node:v8
   * @param value value to serialize
   */
  public serialize(value: unknown): Uint8Array {
    const encoded = v8.serialize(value)
    return new Uint8Array(
      encoded.buffer,
      encoded.byteOffset,
      encoded.byteLength,
    )
  }

  /**
   * Deserializes bytes via node:v8
   * @param bytes serialized payload
   */
  public deserialize(bytes: Uint8Array): unknown {
    return v8.deserialize(bytes)
  }

  /**
   * Parses XML with @eksml/xml
   * @param text raw XML string
   */
  public parseXml(text: string): RuntimeXmlDocument {
    if (NodeRuntime.xmlForbiddenDeclaration.test(text)) {
      const stripped = text.replace(NodeRuntime.xmlNonDeclarationMarkup, ' ')
      if (NodeRuntime.xmlForbiddenDeclaration.test(stripped)) {
        throw new Error('XML declarations are not allowed')
      }
    }

    const parse = this.loadXmlParser()
    let nodes: readonly (EksmlNode | string)[]
    try {
      nodes = parse(text, {
        /**
         * Require well-formed XML
         */
        strict: true,
        /**
         * Decode standard XML entities
         */
        entities: true,
      })
    } catch (cause) {
      throw new Error('Invalid XML', { cause })
    }

    const state: XmlParseState = { nodes: 0 }
    const document: Record<string, RuntimeXmlValue> = Object.create(
      null,
    ) as Record<string, RuntimeXmlValue>
    for (const node of nodes) {
      if (typeof node === 'string') {
        if (node.trim().length > 0) throw new Error('XML text outside root')
        continue
      }

      NodeRuntime.appendXmlNode(document, node, 0, state)
    }

    return document
  }

  /**
   * Loads and caches @eksml/xml on first use
   */
  private loadXmlParser(): EksmlParserModule['parse'] {
    if (this.xmlParse !== null) return this.xmlParse

    const requireFromModule = createRequire(import.meta.url)
    let loaded: EksmlParserModule
    try {
      loaded = requireFromModule('@eksml/xml/parser') as EksmlParserModule
    } catch {
      try {
        loaded = requireFromModule('@eksml/xml') as EksmlParserModule
      } catch (cause) {
        throw new Error('Install @eksml/xml for XML on Node', { cause })
      }
    }

    if (typeof loaded.parse !== 'function') {
      throw new Error('Install @eksml/xml for XML on Node')
    }

    this.xmlParse = loaded.parse
    return this.xmlParse
  }

  /**
   * Converts an @eksml/xml element into the plain object format
   * @param node element node to convert
   * @param depth current nesting level
   * @param state node count tracker
   */
  private static convertXmlNode(
    node: EksmlNode,
    depth: number,
    state: XmlParseState,
  ): RuntimeXmlValue {
    if (depth > NodeRuntime.maxXmlDepth) throw new Error('XML is too deep')

    const element: Record<string, RuntimeXmlValue> = Object.create(
      null,
    ) as Record<string, RuntimeXmlValue>
    let hasAttributes = false
    if (node.attributes !== null) {
      for (const [key, value] of Object.entries(node.attributes)) {
        if (NodeRuntime.forbiddenXmlKeys.has(key)) {
          throw new Error('XML attribute is not allowed')
        }

        element[`@${key}`] = value
        hasAttributes = true
      }
    }

    let hasChildren = false
    let text = ''
    for (const child of node.children) {
      if (typeof child === 'string') {
        text += child
        continue
      }

      hasChildren = true
      NodeRuntime.appendXmlNode(element, child, depth + 1, state)
    }

    if (!hasAttributes && !hasChildren) return text
    if (text.length > 0 && (!hasChildren || text.trim().length > 0)) {
      element['#text'] = text
    }

    return element
  }

  /**
   * Adds one child element onto a parent object, promoting repeats to arrays
   * @param parent target object
   * @param node child element
   * @param depth current nesting level
   * @param state node count tracker
   */
  private static appendXmlNode(
    parent: Record<string, RuntimeXmlValue>,
    node: EksmlNode,
    depth: number,
    state: XmlParseState,
  ): void {
    state.nodes += 1
    if (state.nodes > NodeRuntime.maxXmlNodes) {
      throw new Error('XML has too many nodes')
    }

    const tag = node.tagName
    if (NodeRuntime.forbiddenXmlKeys.has(tag)) {
      throw new Error('XML tag is not allowed')
    }

    const value = NodeRuntime.convertXmlNode(node, depth, state)
    const existing = parent[tag]
    if (existing === undefined) {
      parent[tag] = value
      return
    }

    if (Array.isArray(existing)) {
      existing.push(value)
      return
    }

    parent[tag] = [existing, value]
  }

  /**
   * Spawns a child process with IPC
   * @param options script, args, env and callbacks
   */
  public spawnProcess(options: RuntimeSpawnOptions): RuntimeProcess {
    return new NodeProcessAdapter(options)
  }

  /**
   * Spawns a worker thread
   * @param options script, args and env
   */
  public spawnThread(options: RuntimeThreadOptions): RuntimeThread {
    return new NodeThreadAdapter(options)
  }

  /**
   * Parent channel inside a Node worker, or null
   */
  public workerChannel(): RuntimeWorkerChannel | null {
    return NodeWorkerChannel.current()
  }
}
