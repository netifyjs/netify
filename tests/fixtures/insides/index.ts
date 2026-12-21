import type { LinkPeer } from '../../../src/shard/link/peer/index.ts'
import type { PeerTransport } from '../../../src/shard/link/transport/index.ts'
import type { ShardLink } from '../../../src/shard/index.ts'

/**
 * Reaches the connections inside a link
 * @class
 */
export class LinkInsides {
  /**
   * The connections of a link
   * @param link whose connections
   */
  public static of(link: ShardLink): PeerTransport {
    return Reflect.get(link, 'transport') as PeerTransport
  }

  /**
   * The live connection to another shard
   * @param link whose connection
   * @param shard the other end
   */
  public static peerOf(link: ShardLink, shard: number): LinkPeer {
    const connections = Reflect.get(LinkInsides.of(link), 'connections') as Map<
      number,
      LinkPeer
    >
    const peer = connections.get(shard)
    if (peer === undefined) throw new Error('Shard is not connected')

    return peer
  }
}
