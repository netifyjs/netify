import {
  type AddressInfo,
  type Server,
  type Socket,
  createServer,
} from 'node:net'

import { TestSocket, type TestSocketHandlers } from '../socket/index.ts'

/**
 * Where a test server listens
 */
export type TestListenOptions = {
  /**
   * Address to bind
   */
  readonly hostname?: string

  /**
   * Port to bind
   */
  readonly port?: number

  /**
   * Unix socket path
   */
  readonly unix?: string

  /**
   * Callbacks for every connection
   */
  readonly socket: TestSocketHandlers
}

/**
 * Node server with the methods of a Bun listener
 * @class
 */
export class TestListener {
  /**
   * Server underneath
   */
  private readonly server: Server

  /**
   * Connections still open
   */
  private readonly sockets: Set<Socket>

  /**
   * @param options where to listen and who hears about it
   */
  public constructor(options: TestListenOptions) {
    this.sockets = new Set<Socket>()
    this.server = createServer((raw: Socket): void => {
      this.sockets.add(raw)
      raw.once('close', (): void => {
        this.sockets.delete(raw)
      })
      const socket = new TestSocket(raw, options.socket)
      options.socket.open?.(socket)
    })

    this.server.listen(options.unix ?? options.port ?? 0)
  }

  /**
   * Port it got
   */
  public get port(): number {
    return (this.server.address() as AddressInfo).port
  }

  /**
   * Stops listening
   * @param force hang up on everyone too
   */
  public stop(force = false): void {
    this.server.close()
    if (!force) return

    for (const socket of this.sockets) socket.destroy()
  }
}
