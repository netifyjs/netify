import type { Flushable } from '../../../channel/flush/index.ts'

/**
 * Outbounds with a flush waiting, grouped by the topics they're on
 * @class
 */
export class DueTopics {
  /**
   * Shared by every WebSocket server in the process
   */
  public static readonly shared: DueTopics = new DueTopics()

  /**
   * Waiting outbounds of each topic
   */
  private readonly groups: Map<string, Set<Flushable>>

  /**
   * Starts with nothing waiting
   */
  public constructor() {
    this.groups = new Map<string, Set<Flushable>>()
  }

  /**
   * Notes a waiting flush on a topic
   * @param topic the topic
   * @param outbound who has the flush waiting
   */
  public add(topic: string, outbound: Flushable): void {
    let group = this.groups.get(topic)
    if (group === undefined) {
      group = new Set<Flushable>()
      this.groups.set(topic, group)
    }

    group.add(outbound)
  }

  /**
   * Forgets a waiting flush on a topic
   * @param topic the topic
   * @param outbound who had the flush waiting
   */
  public remove(topic: string, outbound: Flushable): void {
    const group = this.groups.get(topic)
    if (group === undefined) return

    group.delete(outbound)
    if (group.size === 0) this.groups.delete(topic)
  }

  /**
   * Sends the waiting flushes of one topic, or of all of them
   * @param topic the topic, or undefined for every one
   */
  public send(topic?: string): void {
    if (this.groups.size === 0) return

    if (topic !== undefined) {
      const group = this.groups.get(topic)
      if (group === undefined) return

      for (const outbound of group) outbound.send()
      return
    }

    for (const group of this.groups.values()) {
      for (const outbound of group) outbound.send()
    }
  }
}
