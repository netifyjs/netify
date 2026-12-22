import { Buffer } from 'node:buffer'

import type { Flushable } from '../../../channel/flush/flushable/index.ts'
import { FlushScheduler } from '../../../channel/flush/scheduler/index.ts'
import type { NodeWebSocketAdapter } from '../socket/index.ts'

/**
 * Frames published to one audience in a row, sent to each member in one go
 * @class
 */
export class NodeTopicBatch<T> implements Flushable {
  /**
   * Most framed bytes a batch holds
   */
  public static readonly limit: number = 16 * 1024

  /**
   * Byte capacity of each forward-only encoding slab
   */
  private static readonly slabCapacity: number = 64 * 1024

  /**
   * Who the batch goes to, or null
   */
  private audience: readonly NodeWebSocketAdapter<T>[] | null

  /**
   * Member left out, or null
   */
  private excluded: NodeWebSocketAdapter<T> | null

  /**
   * Members the batch reaches
   */
  private reachedCount: number

  /**
   * Forward-only slab receiving reserved frames
   */
  private buffer: Buffer

  /**
   * Starting offset of the current batch within the slab
   */
  private slabStart: number

  /**
   * Framed bytes waiting
   */
  private size: number

  /**
   * Payload bytes waiting
   */
  private payloadBytes: number

  /**
   * Whether the scheduler has it down for a flush
   */
  private booked: boolean

  /**
   * Starts out closed
   */
  public constructor() {
    this.audience = null
    this.excluded = null
    this.reachedCount = 0
    this.buffer = Buffer.allocUnsafe(NodeTopicBatch.slabCapacity)
    this.slabStart = 0
    this.size = 0
    this.payloadBytes = 0
    this.booked = false
  }

  /**
   * Whether it's collecting frames for anyone
   */
  public get isOpen(): boolean {
    return this.audience !== null
  }

  /**
   * Active slab backing the current reservation
   */
  public get slab(): Buffer {
    return this.buffer
  }

  /**
   * Members the current batch reaches
   */
  public get reached(): number {
    return this.reachedCount
  }

  /**
   * Starts collecting for an audience
   * @param audience every member on the topic
   * @param excluded member to leave out, or null
   * @param reached members it goes to
   */
  public open(
    audience: readonly NodeWebSocketAdapter<T>[],
    excluded: NodeWebSocketAdapter<T> | null,
    reached: number,
  ): void {
    this.audience = audience
    this.excluded = excluded
    this.reachedCount = reached
  }

  /**
   * Reserves space in the slab for one frame, or -1
   * @param audience every member on the topic
   * @param excluded member to leave out, or null
   * @param frameSize encoded frame bytes
   * @param payloadBytes bytes of payload in it
   */
  public reserve(
    audience: readonly NodeWebSocketAdapter<T>[],
    excluded: NodeWebSocketAdapter<T> | null,
    frameSize: number,
    payloadBytes: number,
  ): number {
    if (
      this.audience !== audience ||
      this.excluded !== excluded ||
      this.size + frameSize > NodeTopicBatch.limit
    ) {
      return -1
    }

    if (
      this.size === 0 &&
      this.slabStart + NodeTopicBatch.limit > this.buffer.length
    ) {
      this.buffer = Buffer.allocUnsafe(NodeTopicBatch.slabCapacity)
      this.slabStart = 0
    }

    const offset = this.slabStart + this.size
    this.size += frameSize
    this.payloadBytes += payloadBytes
    return offset
  }

  /**
   * Books a flush at the end of the turn
   */
  public book(): void {
    if (this.booked) return

    this.booked = true
    FlushScheduler.shared.schedule(this)
  }

  /**
   * Sends what's waiting at the end of the turn
   */
  public send(): void {
    this.booked = false
    this.settle()
  }

  /**
   * Hands every member the waiting frames and stops collecting
   */
  public settle(): void {
    const audience = this.audience
    if (audience === null) return

    const { excluded, size, payloadBytes } = this
    this.audience = null
    this.excluded = null
    if (size === 0) return

    const joined = this.buffer.subarray(this.slabStart, this.slabStart + size)
    this.slabStart += size
    this.size = 0
    this.payloadBytes = 0

    const total = audience.length
    for (let index = 0; index < total; index++) {
      const member = audience[index]
      if (member !== undefined && member !== excluded) {
        member.sendBatch(joined, payloadBytes)
      }
    }
  }
}
