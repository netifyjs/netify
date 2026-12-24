/**
 * What a channel needs from the socket underneath it
 */
export type Transport = {
  /**
   * Peer IP as the socket reports it
   */
  readonly remoteAddress: string

  /**
   * Peer port, paired with remoteAddress in logs and replies
   */
  readonly remotePort: number

  /**
   * Thread that holds the socket, if it isn't this one
   */
  readonly thread?: number | undefined

  /**
   * Sends bytes and says how many went out, or -1 if the socket is gone
   * @param bytes what to send
   */
  write(bytes: Uint8Array): number

  /**
   * Sends part of an array without making a view of it
   * @param bytes the array
   * @param offset where to start
   * @param length how many bytes
   */
  writeRange?(bytes: Uint8Array, offset: number, length: number): number

  /**
   * Whether writes retain passed buffers asynchronously after returning
   */
  readonly asyncWrite?: boolean

  /**
   * Sends owned immutable bytes directly without copying
   * @param bytes immutable array to send
   */
  writeOwned?(bytes: Uint8Array): number

  /**
   * Buffers subsequent writes into one syscall batch
   */
  cork?(): void

  /**
   * Flushes a buffered batch of writes
   */
  uncork?(): void

  /**
   * Settles once an ended socket is gone, or null if it is already
   */
  readonly released?: Promise<void> | null

  /**
   * Shuts the socket down once what it holds is sent
   */
  end(): void

  /**
   * Cuts the socket off after a fault
   */
  abort?(): void

  /**
   * Stops reads and says whether the socket can hold them back
   */
  pause(): boolean

  /**
   * Starts reads again
   */
  resume(): void
}
