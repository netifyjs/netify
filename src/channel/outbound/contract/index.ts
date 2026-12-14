/**
 * Where a channel's outgoing bytes wait for the socket
 */
export type Outbound = {
  /**
   * Whether it's below the high water mark
   */
  readonly isWritable: boolean

  /**
   * Bytes waiting to go out
   */
  readonly pendingBytes: number

  /**
   * Bytes the socket has taken so far
   */
  readonly writtenBytes: number

  /**
   * Array that reserved room points into
   */
  readonly stagingBuffer: Uint8Array

  /**
   * Queues a message the head of the pipeline was given, or throws for one it can't send
   * @param message bytes, a buffer or something the transport knows
   */
  write(message: unknown): void

  /**
   * Queues a borrowed byte range directly from an active read buffer
   * @param source array the bytes live in
   * @param start where they begin
   * @param length how many there are
   */
  writeBorrowedRange?(source: Uint8Array, start: number, length: number): void

  /**
   * Queues an immutable byte array by reference without staging
   * @param bytes shared frame bytes
   */
  writeShared?(bytes: Uint8Array): void

  /**
   * Makes room to write into directly and says where it starts, or -1
   * @param size bytes wanted
   */
  reserve(size: number): number

  /**
   * Queues what was written into reserved room
   * @param unused bytes of the room left over
   */
  commit(unused?: number): void

  /**
   * Asks for everything queued to go out
   */
  flush(): void

  /**
   * Sends right away what a flush asked for
   */
  send(): void

  /**
   * Carries on after the socket emptied
   */
  drain(): void

  /**
   * Settles once everything queued so far is out
   */
  flushed(): Promise<void>

  /**
   * Notes the channel's own read starting or ending
   * @param reading whether it's inside a read
   */
  reading(reading: boolean): void

  /**
   * Drops everything waiting and refuses later writes
   * @param error why it stopped
   */
  fail(error: Error): void
}
