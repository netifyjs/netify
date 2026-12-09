import type { Socket, SocketHandler } from 'bun'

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
  private readonly handshaking: Map<Socket<SocketData>, Timer>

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
    this.handshaking = new Map<Socket<SocketData>, Timer>()
  }

  /**
   * The usual callbacks plus a clock on the handshake
   */
  public override handler(): SocketHandler<SocketData> {
    return {
      ...super.handler(),
      /**
       * Starts the clock, then builds the channel
       */
      open: (socket: Socket<SocketData>): void => {
        this.open(socket)
        if (socket.data?.isActive === true) this.arm(socket)
      },
      /**
       * Stops the clock on a finished handshake
       */
      handshake: (socket: Socket<SocketData>): void => {
        this.disarm(socket)
      },
      /**
       * Stops the clock and ends the channel
       */
      close: (socket: Socket<SocketData>, error?: Error): void => {
        this.disarm(socket)
        this.close(socket, error)
      },
    }
  }

  /**
   * Starts the handshake clock for a socket
   * @param socket freshly accepted
   */
  private arm(socket: Socket<SocketData>): void {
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
  private disarm(socket: Socket<SocketData>): void {
    const timer = this.handshaking.get(socket)
    if (timer === undefined) return

    clearTimeout(timer)
    this.handshaking.delete(socket)
  }
}
