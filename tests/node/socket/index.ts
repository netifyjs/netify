import type { Socket } from 'node:net'

/**
 * Callbacks a Bun socket takes
 */
export type TestSocketHandlers = {
  /**
   * Socket is ready
   */
  readonly open?: (socket: TestSocket) => void

  /**
   * Bytes came in
   */
  readonly data?: (socket: TestSocket, bytes: Buffer) => void

  /**
   * Other side finished sending
   */
  readonly end?: (socket: TestSocket) => void

  /**
   * Socket has gone
   */
  readonly close?: (socket: TestSocket) => void

  /**
   * Socket broke
   */
  readonly error?: (socket: TestSocket, error: Error) => void
}

/**
 * Node socket with the methods of a Bun one
 * @class
 */
export class TestSocket {
  /**
   * Socket underneath
   */
  private readonly socket: Socket

  /**
   * @param socket socket to wrap
   * @param handlers who hears about it
   */
  public constructor(socket: Socket, handlers: TestSocketHandlers) {
    this.socket = socket
    socket.setNoDelay(true)
    socket.on('data', (bytes: Buffer): void => {
      handlers.data?.(this, bytes)
    })
    socket.on('end', (): void => {
      handlers.end?.(this)
    })
    socket.on('close', (): void => {
      handlers.close?.(this)
    })
    socket.on('error', (error: Error): void => {
      handlers.error?.(this, error)
    })
  }

  /**
   * Sends bytes and says how many
   * @param bytes text or bytes
   */
  public write(bytes: string | Uint8Array): number {
    this.socket.write(bytes)
    return Buffer.byteLength(bytes)
  }

  /**
   * Finishes sending
   * @param bytes last words
   */
  public end(bytes?: string | Uint8Array): void {
    if (bytes !== undefined) this.socket.write(bytes)
    this.socket.end()
  }
}
