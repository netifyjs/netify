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
  public static readonly lead: number = 2

  /**
   * Values per message
   */
  public static readonly stride: number = 5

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
    return LinkBatch.flatten(this.messages)
  }

  /**
   * Lays messages out into a dense flat array
   * @param messages what goes to the shard
   */
  public static flatten(messages: readonly ShardMessage[]): unknown[] {
    const flat = new Array<unknown>(
      LinkBatch.lead + messages.length * LinkBatch.stride,
    )
    const first = messages[0]
    flat[0] = first?.from
    flat[1] = first?.to

    let at = LinkBatch.lead
    for (const message of messages) {
      flat[at] =
        message.kind === 'send' ? 0 : message.kind === 'request' ? 1 : 2
      flat[at + 1] = message.kind === 'reply' ? '' : message.topic
      flat[at + 2] = message.id
      flat[at + 3] = message.data
      flat[at + 4] = message.error
      at += LinkBatch.stride
    }

    return flat
  }

  /**
   * Whether a decoded flat list holds valid message tuples
   * @param flat what came out of the frame
   */
  public static isValid(flat: unknown): flat is readonly unknown[] {
    if (!Array.isArray(flat)) return false
    if (
      flat.length < LinkBatch.lead ||
      (flat.length - LinkBatch.lead) % LinkBatch.stride !== 0
    ) {
      return false
    }

    const from: unknown = flat[0]
    const to: unknown = flat[1]
    if (typeof from !== 'number' || !Number.isInteger(from)) return false
    if (typeof to !== 'number' || !Number.isInteger(to)) return false

    for (let at = LinkBatch.lead; at < flat.length; at += LinkBatch.stride) {
      const rawKind: unknown = flat[at]
      const topic: unknown = flat[at + 1]
      const id: unknown = flat[at + 2]
      const error: unknown = flat[at + 4]
      if (
        typeof rawKind !== 'number' ||
        !Number.isInteger(rawKind) ||
        rawKind < 0 ||
        rawKind >= LinkBatch.kinds.length
      ) {
        return false
      }

      if (typeof topic !== 'string') return false
      if (typeof id !== 'number' || !Number.isInteger(id)) return false
      if (error !== null && typeof error !== 'string') return false
    }

    return true
  }

  /**
   * Reads messages back out of a flat list, or null
   * @param flat what came out of the frame
   */
  public static gather(flat: unknown): LinkBatch | null {
    if (!LinkBatch.isValid(flat)) return null

    const from = flat[0] as number
    const to = flat[1] as number
    const messages: ShardMessage[] = []
    for (let at = LinkBatch.lead; at < flat.length; at += LinkBatch.stride) {
      const kind = LinkBatch.kinds[flat[at] as number]
      if (kind === undefined) return null

      messages.push({
        kind,
        from,
        to,
        topic: flat[at + 1] as string,
        id: flat[at + 2] as number,
        data: flat[at + 3],
        error: flat[at + 4] as string | null,
      })
    }

    return new LinkBatch(messages)
  }
}
