import { BunSocketBuffers } from '../../runtime/bun/buffers/index.ts'
import type { RuntimeUdpBufferKind } from '../../runtime/types/index.ts'

/**
 * Which of a socket's two kernel buffers
 */
export type SocketBufferKind = RuntimeUdpBufferKind

/**
 * Sizes the kernel buffers of a socket descriptor
 * @class
 */
export class SocketBuffers {
  /**
   * Underlying descriptor sizer
   */
  private readonly inner: BunSocketBuffers

  /**
   * @param descriptor socket file descriptor
   */
  private constructor(descriptor: number) {
    this.inner = BunSocketBuffers.of(descriptor)
  }

  /**
   * The buffers of one socket
   * @param descriptor socket file descriptor
   */
  public static of(descriptor: number): SocketBuffers {
    return new SocketBuffers(descriptor)
  }

  /**
   * Asks for a buffer size and gives back the bytes the system granted
   * @param kind which buffer
   * @param size bytes to ask for
   */
  public resize(kind: SocketBufferKind, size: number): number {
    return this.inner.resize(kind, size)
  }
}
