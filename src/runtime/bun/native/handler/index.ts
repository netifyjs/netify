import type { NativeBunSocket } from '../socket/index.ts'

/**
 * Structural shape of a native Bun socket handler
 */
export type NativeBunSocketHandler<T> = {
  /**
   * Requested binary payload type
   */
  readonly binaryType: 'uint8array'

  /**
   * Connection opened callback
   */
  readonly open?: (socket: NativeBunSocket<T>) => void

  /**
   * Incoming chunk callback
   */
  readonly data?: (socket: NativeBunSocket<T>, bytes: Uint8Array) => void

  /**
   * Backpressure drained callback
   */
  readonly drain?: (socket: NativeBunSocket<T>) => void

  /**
   * Transport error callback
   */
  readonly error?: (socket: NativeBunSocket<T>, error: Error) => void

  /**
   * Connection failure callback
   */
  readonly connectError?: (socket: NativeBunSocket<T>, error: Error) => void

  /**
   * Idle timeout callback
   */
  readonly timeout?: (socket: NativeBunSocket<T>) => void

  /**
   * Socket closed callback
   */
  readonly close?: (socket: NativeBunSocket<T>, error?: Error) => void

  /**
   * TLS handshake result callback
   */
  readonly handshake?: (
    socket: NativeBunSocket<T>,
    success: boolean,
    authorizationError: Error | null,
  ) => void
}
