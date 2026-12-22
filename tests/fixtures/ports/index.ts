import { once } from 'node:events'
import { type Server, createServer } from 'node:net'

/**
 * Hands out ports no other test run is using
 * @class
 */
export class TestPorts {
  /**
   * First port tests may use
   */
  private static readonly first: number = 20_000

  /**
   * Ports in a block, its guard included
   */
  private static readonly size: number = 16

  /**
   * How many blocks there are
   */
  private static readonly blocks: number = 750

  /**
   * Takes 15 free ports in a row and gives back the first
   */
  public async take(): Promise<number> {
    for (let attempt = 0; attempt < TestPorts.blocks; attempt++) {
      const block = Math.floor(Math.random() * TestPorts.blocks)
      const guard = TestPorts.first + block * TestPorts.size
      const held = await this.hold(guard)
      if (held === null) continue
      if (await this.isFree(guard + 1)) return guard + 1

      held.close()
    }

    throw new Error('No free ports')
  }

  /**
   * Whether a whole block is free after its guard
   * @param base first port to try
   */
  private async isFree(base: number): Promise<boolean> {
    for (let offset = 0; offset < TestPorts.size - 1; offset++) {
      const held = await this.hold(base + offset)
      if (held === null) return false

      held.close()
      await once(held, 'close')
    }

    return true
  }

  /**
   * Listens on a port for as long as the tests run, or null
   * @param port port to listen on
   */
  private async hold(port: number): Promise<Server | null> {
    const server = createServer().unref()
    try {
      server.listen({ port, host: '0.0.0.0' })
      await once(server, 'listening')
      return server
    } catch {
      return null
    }
  }
}
