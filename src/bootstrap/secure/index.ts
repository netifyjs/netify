import type {
  RuntimeSocket,
  RuntimeSocketHandler,
  RuntimeTimeout,
} from '../../runtime/types/index.ts'

import {
  Dispatcher,
  type DispatcherEvents,
  type Initializer,
  type SocketData,
  type SocketOptions,
} from '../dispatcher/index.ts'

/**
 * Dispatcher for TLS sockets that drops handshakes taking too long
 * @class
 */
export class SecureDispatcher extends Dispatcher {
  /**
   * Milliseconds a handshake may take
   */
  private readonly handshakeTimeout: number

  /**
   * Clocks for sockets still shaking hands
   */
  private readonly handshaking: Map<RuntimeSocket<SocketData>, RuntimeTimeout>

  /**
   * One per TLS listener, shared by every socket it accepts
   * @param initializer adds handlers to each new channel
   * @param options socket and channel settings
   * @param events hears about channels opening or failing
   * @param handshakeTimeout milliseconds a handshake may take
   */
  public constructor(
    initializer: Initializer,
    options: SocketOptions,
    events: DispatcherEvents,
    handshakeTimeout: number,
  ) {
    super(initializer, options, events)

    this.handshakeTimeout = handshakeTimeout
    this.handshaking = new Map<RuntimeSocket<SocketData>, RuntimeTimeout>()
  }

  /**
   * The usual callbacks plus handshake gating and a clock on the handshake
   */
  public override handler(): RuntimeSocketHandler<SocketData> {
    return {
      ...super.handler(),
      /**
       * Prepares the channel and arms the handshake clock
       */
      open: (socket: RuntimeSocket<SocketData>): void => {
        const channel = this.prepare(socket)
        if (channel !== null) this.arm(socket)
      },
      /**
       * Forwards decrypted bytes only once the channel is active
       */
      data: (socket: RuntimeSocket<SocketData>, bytes: Uint8Array): void => {
        if (socket.data?.isActive !== true) return

        socket.data.receiveBytes(bytes)
      },
      /**
       * Activates the channel after a successful TLS handshake, or drops the socket
       */
      handshake: (
        socket: RuntimeSocket<SocketData>,
        success: boolean,
        authorizationError: Error | null,
      ): void => {
        this.disarm(socket)

        const channel = socket.data
        if (!success) {
          socket.terminate()
          channel?.ended()
          this.fail(authorizationError ?? new Error('TLS handshake failed'))
          return
        }

        if (channel?.isOpen !== true) return

        this.activate(channel)
      },
      /**
       * Stops the clock and ends the channel
       */
      close: (socket: RuntimeSocket<SocketData>, error?: Error): void => {
        this.disarm(socket)
        this.close(socket, error)
      },
    }
  }

  /**
   * Starts the handshake clock for a socket
   * @param socket freshly accepted
   */
  private arm(socket: RuntimeSocket<SocketData>): void {
    if (this.handshakeTimeout <= 0) return

    const timer = setTimeout((): void => {
      this.handshaking.delete(socket)
      socket.terminate()
    }, this.handshakeTimeout)
    timer.unref()

    this.handshaking.set(socket, timer)
  }

  /**
   * Stops a socket's handshake clock
   * @param socket the socket
   */
  private disarm(socket: RuntimeSocket<SocketData>): void {
    const timer = this.handshaking.get(socket)
    if (timer === undefined) return

    clearTimeout(timer)
    this.handshaking.delete(socket)
  }
}
