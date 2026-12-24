import type { RuntimeWorkerChannel } from '../../runtime/types/index.ts'
import { TcpThreadHost } from '../../tcp/threads/host/index.ts'
import { UdpThreadHost } from '../../udp/threads/host/index.ts'
import { WebSocketThreadHost } from '../../websocket/threads/host/index.ts'
import type { ThreadHost } from '../host/index.ts'
import type { ThreadStart } from '../start/index.ts'

/**
 * Sets a connection thread up and keeps it alive
 * @class
 */
export class ThreadEntry {
  /**
   * Way to the main thread
   */
  private readonly channel: RuntimeWorkerChannel

  /**
   * What holds the sockets, or null
   */
  private host: ThreadHost | null

  /**
   * @param channel way to the main thread
   */
  public constructor(channel: RuntimeWorkerChannel) {
    this.channel = channel
    this.host = null
  }

  /**
   * Waits for the main thread
   */
  public start(): void {
    const report = (error: unknown): void => {
      if (this.host === null) throw error
      this.host.fault(error)
    }

    process.on('uncaughtException', report)
    process.on('unhandledRejection', report)
    this.channel.onMessage((message: unknown): void => {
      if (this.host === null) this.host = this.open(message as ThreadStart)
      else this.host.handle(message)
    })
  }

  /**
   * Host for what the main thread serves
   * @param start first thing the main thread said
   */
  private open(start: ThreadStart): ThreadHost {
    switch (start.transport) {
      case 'websocket':
        return new WebSocketThreadHost(this.channel, start)
      case 'tcp':
        return new TcpThreadHost(this.channel, start)
      case 'udp':
        return new UdpThreadHost(this.channel, start)
    }
  }
}
