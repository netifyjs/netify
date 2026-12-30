import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import { RingQueue } from '../../../buffer/queue/index.ts'
import type { QueuedMessage } from '../queued/index.ts'

/**
 * Overflow queue for messages beyond the single pending slot
 * @class
 */
export class MessageBacklog {
  /**
   * Queued messages in send order
   */
  private readonly messages: RingQueue<QueuedMessage>

  /**
   * Whether each queued message is lent for the read
   */
  private readonly lent: RingQueue<boolean>

  /**
   * Exact byte lengths lined up with messages
   */
  private readonly sizes: RingQueue<number>

  /**
   * Queued messages that are still lent
   */
  private lendingCount: number

  /**
   * Starts with empty ring queues
   */
  public constructor() {
    this.messages = new RingQueue<QueuedMessage>()
    this.lent = new RingQueue<boolean>()
    this.sizes = new RingQueue<number>()
    this.lendingCount = 0
  }

  /**
   * Whether no messages are queued
   */
  public get isEmpty(): boolean {
    return this.messages.isEmpty
  }

  /**
   * Number of queued messages
   */
  public get length(): number {
    return this.messages.length
  }

  /**
   * Number of lent messages still queued
   */
  public get lending(): number {
    return this.lendingCount
  }

  /**
   * Appends one message to the backlog
   * @param message payload to queue
   * @param bytes exact byte length
   * @param isLent whether the buffer belongs to an active read
   */
  public push(message: QueuedMessage, bytes: number, isLent: boolean): void {
    this.messages.push(message)
    this.lent.push(isLent)
    this.sizes.push(bytes)
    if (isLent) this.lendingCount += 1
  }

  /**
   * Returns the oldest queued message, or undefined
   */
  public peek(): QueuedMessage | undefined {
    return this.messages.peek()
  }

  /**
   * Returns the byte length of the oldest queued message
   */
  public peekSize(): number {
    return this.sizes.peek() ?? 0
  }

  /**
   * Removes the oldest queued message and returns its byte length
   */
  public shift(): number {
    this.messages.shift()
    const bytes = this.sizes.shift() ?? 0
    if (this.lent.shift() === true) this.lendingCount -= 1

    return bytes
  }

  /**
   * Copies lent buffers still waiting in the backlog
   */
  public keep(): void {
    if (this.lendingCount === 0) return

    const count = this.messages.length
    for (let index = 0; index < count; index++) {
      const message = this.messages.shift()
      const isLent = this.lent.shift() === true
      const bytes = this.sizes.shift() ?? 0
      if (message === undefined) break

      this.messages.push(
        isLent && message instanceof Uint8Array
          ? RuntimeBytesHelper.copyOf(message)
          : message,
      )
      this.lent.push(false)
      this.sizes.push(bytes)
    }

    this.lendingCount = 0
  }

  /**
   * Drops all queued messages
   */
  public clear(): void {
    this.messages.clear()
    this.lent.clear()
    this.sizes.clear()
    this.lendingCount = 0
  }
}
