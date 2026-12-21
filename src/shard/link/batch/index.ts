import type { ShardKind, ShardMessage } from '../../envelope/index.ts'

/**
 * Packs messages for one shard into a flat list
 * @class
 */
export class LinkBatch {
  /**
   * Message kinds by the number that stands for them
   */
  private static readonly kinds: readonly ShardKind[] = [
    'send',
    'request',
    'reply',
  ]

  /**
   * Values in front of the first message
   */
  private static readonly lead: number = 2

  /**
   * Values per message
   */
  private static readonly stride: number = 5

  /**
   * What goes to the shard
   */
  public readonly messages: readonly ShardMessage[]

  /**
   * @param messages what goes to the shard
   */
  public constructor(messages: readonly ShardMessage[]) {
    this.messages = messages
  }

  /**
   * Lays the messages out flat
   */
  public flatten(): unknown[] {
    const first = this.messages[0]
    const flat: unknown[] = [first?.from, first?.to]
    for (const message of this.messages) {
      flat.push(
        LinkBatch.kinds.indexOf(message.kind),
        message.kind === 'reply' ? '' : message.topic,
        message.id,
        message.data,
        message.error,
      )
    }

    return flat
  }

  /**
   * Reads messages back out of a flat list, or null
   * @param flat what came out of the frame
   */
  public static gather(flat: unknown): LinkBatch | null {
    if (!Array.isArray(flat)) return null
    if ((flat.length - LinkBatch.lead) % LinkBatch.stride !== 0) return null

    const from: unknown = flat[0]
    const to: unknown = flat[1]
    if (typeof from !== 'number' || !Number.isInteger(from)) return null
    if (typeof to !== 'number' || !Number.isInteger(to)) return null

    const messages: ShardMessage[] = []
    for (let at = LinkBatch.lead; at < flat.length; at += LinkBatch.stride) {
      const kind = LinkBatch.kinds[flat[at] as number]
      const topic: unknown = flat[at + 1]
      const id: unknown = flat[at + 2]
      const data: unknown = flat[at + 3]
      const error: unknown = flat[at + 4]
      if (kind === undefined || typeof topic !== 'string') return null
      if (typeof id !== 'number' || !Number.isInteger(id)) return null
      if (error !== null && typeof error !== 'string') return null

      messages.push({ kind, from, to, topic, id, data, error })
    }

    return new LinkBatch(messages)
  }
}
