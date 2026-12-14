import { BunRuntime } from './bun/index.ts'
import { NodeRuntime } from './node/index.ts'
import type { RuntimeAdapter } from './types/index.ts'

export { BunRuntime } from './bun/index.ts'
export { RuntimeBytesHelper } from './bytes/index.ts'
export { NodeRuntime } from './node/index.ts'
export type {
  RuntimeAdapter,
  RuntimeBytes,
  RuntimeConnectOptions,
  RuntimeHeadersInit,
  RuntimeListenOptions,
  RuntimeListener,
  RuntimeProcess,
  RuntimeRedisClient,
  RuntimeServeWebSocketOptions,
  RuntimeSocket,
  RuntimeSocketHandler,
  RuntimeSpawnOptions,
  RuntimeThread,
  RuntimeThreadOptions,
  RuntimeTimeout,
  RuntimeTlsOptions,
  RuntimeTlsSource,
  RuntimeUdpBufferKind,
  RuntimeUdpBufferResize,
  RuntimeUdpHandler,
  RuntimeUdpOptions,
  RuntimeUdpRemoteAddress,
  RuntimeUdpSocket,
  RuntimeWebSocket,
  RuntimeWebSocketHandler,
  RuntimeWebSocketServer,
  RuntimeWebSocketUpgradeOptions,
  RuntimeWorkerChannel,
  RuntimeXmlDocument,
  RuntimeXmlElement,
  RuntimeXmlValue,
} from './types/index.ts'

/**
 * Holds the active runtime adapter
 * @class
 */
export class Runtime {
  /**
   * Whether the process runs on Bun
   */
  private static readonly detectedBun: boolean =
    typeof (globalThis as { readonly Bun?: unknown }).Bun !== 'undefined'

  /**
   * Shared Bun adapter, or null
   */
  private static bunInstance: RuntimeAdapter | null = null

  /**
   * Shared Node adapter, or null
   */
  private static nodeInstance: RuntimeAdapter | null = null

  /**
   * Active runtime adapter
   */
  private static active: RuntimeAdapter = Runtime.detectedBun
    ? Runtime.bun()
    : Runtime.node()

  /**
   * Adapter captured by this handle
   */
  public readonly adapter: RuntimeAdapter

  /**
   * @param adapter runtime adapter to hold
   */
  public constructor(adapter: RuntimeAdapter = Runtime.active) {
    this.adapter = adapter
  }

  /**
   * Active runtime adapter
   */
  public static get current(): RuntimeAdapter {
    return Runtime.active
  }

  /**
   * True on Bun
   */
  public static get isBun(): boolean {
    return Runtime.detectedBun
  }

  /**
   * Swaps in a custom runtime adapter
   * @param adapter replacement adapter
   */
  public static use(adapter: RuntimeAdapter): void {
    Runtime.active = adapter
  }

  /**
   * Restores the detected runtime adapter
   */
  public static reset(): void {
    Runtime.active = Runtime.detectedBun ? Runtime.bun() : Runtime.node()
  }

  /**
   * Shared Bun adapter
   */
  public static bun(): RuntimeAdapter {
    Runtime.bunInstance ??= new BunRuntime()
    return Runtime.bunInstance
  }

  /**
   * Shared Node adapter
   */
  public static node(): RuntimeAdapter {
    Runtime.nodeInstance ??= new NodeRuntime()
    return Runtime.nodeInstance
  }
}
