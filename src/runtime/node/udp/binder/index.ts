import type * as dgram from 'node:dgram'

import type { RuntimeUdpOptions } from '../../../types/index.ts'

/**
 * Binds, connects and closes a raw Node dgram socket during setup
 * @class
 */
export class NodeUdpBinder {
  /**
   * Underlying Node dgram socket
   */
  private readonly raw: dgram.Socket

  /**
   * @param raw Node dgram socket
   */
  public constructor(raw: dgram.Socket) {
    this.raw = raw
  }

  /**
   * Closes the dgram socket without throwing if already closed
   */
  public closeQuietly(): void {
    try {
      this.raw.close()
    } catch {
      return
    }
  }

  /**
   * Binds the socket to the requested address and port
   * @param options bind options
   * @param setReject registers or clears the active setup reject handler
   */
  public bind(
    options: RuntimeUdpOptions,
    setReject: (reject: ((error: Error) => void) | null) => void,
  ): Promise<void> {
    const raw = this.raw
    return new Promise<void>(
      (resolve: () => void, reject: (error: Error) => void): void => {
        const onListening = (): void => {
          setReject(null)
          resolve()
        }

        setReject((error: Error): void => {
          raw.removeListener('listening', onListening)
          reject(error)
        })

        raw.once('listening', onListening)

        const port = options.port ?? 0
        try {
          if (options.hostname === undefined) {
            raw.bind(port)
            return
          }

          raw.bind(port, options.hostname)
        } catch (error) {
          setReject(null)
          raw.removeListener('listening', onListening)
          reject(error instanceof Error ? error : new Error('UDP bind failed'))
        }
      },
    )
  }

  /**
   * Connects the socket to a single remote peer
   * @param port peer port
   * @param hostname peer host
   * @param setReject registers or clears the active setup reject handler
   */
  public connect(
    port: number,
    hostname: string,
    setReject: (reject: ((error: Error) => void) | null) => void,
  ): Promise<void> {
    const raw = this.raw
    return new Promise<void>(
      (resolve: () => void, reject: (error: Error) => void): void => {
        const onConnect = (): void => {
          setReject(null)
          resolve()
        }

        setReject((error: Error): void => {
          raw.removeListener('connect', onConnect)
          reject(error)
        })

        raw.once('connect', onConnect)
        try {
          raw.connect(port, hostname)
        } catch (error) {
          setReject(null)
          raw.removeListener('connect', onConnect)
          reject(
            error instanceof Error ? error : new Error('UDP connect failed'),
          )
        }
      },
    )
  }
}
