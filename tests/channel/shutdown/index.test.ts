import { describe, expect, test } from 'bun:test'
import { join } from 'node:path'

import { ServerBootstrap } from '../../../src/bootstrap/index.ts'
import {
  InboundHandlerAdapter,
  ShutdownEvent,
  type Channel,
  type HandlerContext,
} from '../../../src/channel/index.ts'

/**
 * Closes the channel when told the server is stopping
 * @class
 */
class Leaver extends InboundHandlerAdapter<unknown> {
  /**
   * Leaves on shutdown
   * @param context used to close
   * @param event anything fired down the pipeline
   */
  public override userEventTriggered(
    context: HandlerContext,
    event: unknown,
  ): Promise<void> | void {
    if (event instanceof ShutdownEvent) return context.close()
  }
}

/**
 * Opens a client to the server
 * @param port where the server listens
 */
const client = (port: number): Promise<unknown> =>
  Bun.connect({
    hostname: '127.0.0.1',
    port,
    socket: {
      /**
       * Nothing to do with it
       */
      data: (): void => {
        return
      },
    },
  })

describe('ServerChannel.shutdownGracefully', (): void => {
  test('waits for channels to leave, then closes the rest', async (): Promise<void> => {
    const child = Bun.spawn([
      process.execPath,
      join(import.meta.dir, '../../fixtures/graceful/index.ts'),
    ])
    const polite = await new ServerBootstrap()
      .childHandler((channel: Channel): void => {
        channel.pipeline.addLast<Leaver>('leaver', new Leaver())
      })
      .bind({ hostname: '127.0.0.1', port: 0 })
    const stubborn = await new ServerBootstrap()
      .childHandler((): void => {
        return
      })
      .bind({ hostname: '127.0.0.1', port: 0 })
    await Promise.all([client(polite.port), client(stubborn.port)])
    await Bun.sleep(50)

    const start = performance.now()
    await polite.shutdownGracefully(5000)
    const early = performance.now() - start
    await stubborn.shutdownGracefully(200)
    const late = performance.now() - start - early
    const code = await child.exited

    expect<number>(early).toBeLessThan(1000)
    expect<number>(late).toBeGreaterThanOrEqual(190)
    expect<boolean>(polite.isOpen).toBe(false)
    expect<number>(stubborn.channels.length).toBe(0)
    expect<number>(code).toBe(0)
    expect<number>(performance.now() - start).toBeLessThan(3000)
  })
})
