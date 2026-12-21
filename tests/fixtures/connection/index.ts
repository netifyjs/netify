import type { LinkPeer } from '../../../src/shard/link/peer/index.ts'
import type { PeerTransport } from '../../../src/shard/link/transport/index.ts'
import type { ShardLink } from '../../../src/shard/index.ts'

/**
 * The live connection of a link to another shard
 * @param link whose connection
 * @param shard the other end
 */
export const peerOf = (link: ShardLink, shard: number): LinkPeer => {
  const transport = Reflect.get(link, 'transport') as PeerTransport
  const connections = Reflect.get(transport, 'connections') as Map<
    number,
    LinkPeer
  >
  const peer = connections.get(shard)
  if (peer === undefined) throw new Error('Shard is not connected')

  return peer
}
