import { Admission } from '../../admission/index.ts'
import type { DispatcherEvents } from '../dispatcher/index.ts'
import type { ServerOptions } from '../server/bootstrap/index.ts'

/**
 * Decides which sockets a server keeps, before and after a TLS handshake
 * @class
 */
export class AdmissionGate {
  /**
   * Connection limits, or null
   */
  private readonly admission: Admission | null

  /**
   * The caller's own say, or null
   */
  private readonly filter: ((address: string) => boolean) | null

  /**
   * Whether sockets shake hands before they open
   */
  private readonly secure: boolean

  /**
   * Sockets let in that haven't opened yet, by address
   */
  private readonly early: Map<string, number>

  /**
   * @param options limits, filter and TLS settings
   */
  public constructor(options: ServerOptions) {
    const total = options.maxConnections ?? Number.POSITIVE_INFINITY
    const perAddress =
      options.maxConnectionsPerAddress ?? Number.POSITIVE_INFINITY
    const limited = Number.isFinite(total) || Number.isFinite(perAddress)

    this.admission = limited ? new Admission(total, perAddress) : null
    this.filter = options.admit ?? null
    this.secure = options.tls !== undefined
    this.early = new Map<string, number>()
  }

  /**
   * Admission callbacks for the dispatcher, none if everyone may come in
   */
  public get events(): Pick<DispatcherEvents, 'admit' | 'release'> {
    const admission = this.admission
    if (admission === null && this.filter === null) return {}

    const admit = (address: string): boolean => this.admit(address)
    if (admission === null) return { admit }

    return {
      admit,
      /**
       * Frees the slot a connection held
       * @param address the peer's IP
       */
      release: (address: string): void => {
        admission.release(address)
      },
    }
  }

  /**
   * Hook for sockets that still have to shake hands, or undefined
   */
  public get onRawConnection():
    ((address: string) => (() => void) | false) | undefined {
    if (!this.secure) return undefined
    if (this.admission === null && this.filter === null) return undefined

    return (address: string): (() => void) | false => this.admitEarly(address)
  }

  /**
   * Whether an opened socket may stay
   * @param address the peer's IP
   */
  private admit(address: string): boolean {
    return this.settle(address) || this.allows(address)
  }

  /**
   * Lets a socket in ahead of its handshake, returning how to undo it
   * @param address the peer's IP
   */
  private admitEarly(address: string): (() => void) | false {
    if (!this.allows(address)) return false

    this.early.set(address, (this.early.get(address) ?? 0) + 1)
    let released = false
    return (): void => {
      if (released) return

      released = true
      this.settle(address)
      this.admission?.release(address)
    }
  }

  /**
   * Takes back one early admission, false if there wasn't any
   * @param address the peer's IP
   */
  private settle(address: string): boolean {
    const waiting = this.early.get(address) ?? 0
    if (waiting === 0) return false

    if (waiting === 1) this.early.delete(address)
    else this.early.set(address, waiting - 1)

    return true
  }

  /**
   * Asks the filter and the limits
   * @param address the peer's IP
   */
  private allows(address: string): boolean {
    if (this.filter?.(address) === false) return false

    return this.admission?.admit(address) ?? true
  }
}
