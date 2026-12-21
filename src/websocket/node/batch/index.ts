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
  private reached: number

  /**
   * Frames waiting, oldest first
   */
  private frames: Uint8Array[]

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
    this.reached = 0
    this.frames = []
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
    this.reached = reached
  }

  /**
   * Takes a frame for the same audience and counts who it reaches, or -1
   * @param audience every member on the topic
   * @param excluded member to leave out, or null
   * @param frame whole frame to send
   * @param payloadBytes bytes of payload in it
   */
  public add(
    audience: readonly NodeWebSocketAdapter<T>[],
    excluded: NodeWebSocketAdapter<T> | null,
    frame: Uint8Array,
    payloadBytes: number,
  ): number {
    if (
      this.audience !== audience ||
      this.excluded !== excluded ||
      this.size + frame.length > NodeTopicBatch.limit
    ) {
      return -1
    }

    this.frames.push(frame)
    this.size += frame.length
    this.payloadBytes += payloadBytes
    return this.reached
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

    const { excluded, frames, size, payloadBytes } = this
    this.audience = null
    this.excluded = null
    if (frames.length === 0) return

    this.frames = []
    this.size = 0
    this.payloadBytes = 0

    const joined = Buffer.concat(frames, size)
    for (const member of audience) {
      if (member !== excluded) member.sendBatch(joined, payloadBytes)
    }
  }
}
