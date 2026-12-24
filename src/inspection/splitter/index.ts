import type { Channel } from '../../channel/connection/index.ts'
import type { ReliablePeer } from '../../reliable/peer/peer/index.ts'
import type { ListenerProbe } from '../listener/index.ts'
import type { ProbedThread } from '../thread/index.ts'

/**
 * A handler with many connections on one channel
 */
export type ConnectionSplitter = {
  /**
   * Looks at every connection up close
   * @param channel the channel it's on
   * @param address where the channel listens
   * @param threads how its connection threads are doing
   */
  probe(
    channel: Channel,
    address: string,
    threads?: () => readonly ProbedThread[],
  ): ListenerProbe<ReliablePeer>
}
