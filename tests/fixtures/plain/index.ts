import { Channel } from '../../../src/channel/index.ts'
import { MemoryLogger } from '../logger/index.ts'
import { FakeTransport } from '../transport/index.ts'

/**
 * An open channel with nothing in its pipeline
 */
export const createChannel = (): Channel => {
  const channel = new Channel(new FakeTransport(), {
    logger: new MemoryLogger(),
  })
  channel.activate()
  return channel
}
