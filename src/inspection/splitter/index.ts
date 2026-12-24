import type { Channel } from '../../channel/connection/index.ts'
import type { ReliablePeer } from '../../reliable/peer/peer/index.ts'
import type { ListenerProbe } from '../listener/index.ts'

/**
 * A handler with many connections on one channel
 */
export type ConnectionSplitter = {
  /**
   * Looks at every connection up close
   * @param channel the channel it's on
   * @param address where the channel listens
   */
  probe(channel: Channel, address: string): ListenerProbe<ReliablePeer>
}
