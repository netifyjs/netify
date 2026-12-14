import { Admission } from '../../../bootstrap/admission/index.ts'
import type { Pipeline } from '../../../channel/pipeline/index.ts'
import { LengthFieldBasedFrameDecoder } from '../../../codec/length/index.ts'

/**
 * Keeps connections that haven't proved themselves few and their frames small
 * @class
 */
export class LinkGate {
  /**
   * Largest frame before a connection is trusted
   */
  public static readonly handshakeFrame: number = 256

  /**
   * Untrusted connections allowed from one remote host at once
   */
  public static readonly perAddressLimit: number = 64

  /**
   * Largest frame once it is
   */
  private readonly frameLimit: number

  /**
   * Untrusted connections allowed at once
   */
  private readonly limit: number

  /**
   * Untrusted connections allowed from one remote host at once
   */
  private readonly perAddressMax: number

  /**
   * Untrusted connections open now by peer group
   */
  private readonly perAddress: Map<string, number>

  /**
   * Untrusted connections open now
   */
  private strangers: number

  /**
   * @param frameLimit largest frame a trusted connection sends
   * @param limit untrusted connections allowed at once
   * @param perAddressMax untrusted connections allowed from one host
   */
  public constructor(
    frameLimit: number,
    limit: number,
    perAddressMax: number = LinkGate.perAddressLimit,
  ) {
    this.frameLimit = frameLimit
    this.limit = limit
    this.perAddressMax = perAddressMax
    this.perAddress = new Map<string, number>()
    this.strangers = 0
  }

  /**
   * Length framing that takes frames up to a size
   * @param maxFrameLength largest frame let through
   */
  public static frames(maxFrameLength: number): LengthFieldBasedFrameDecoder {
    return new LengthFieldBasedFrameDecoder({
      /**
       * Anything longer closes the connection
       */
      maxFrameLength,
      /**
       * Four byte length in front of each frame
       */
      lengthFieldLength: 4,
      /**
       * Handlers get the frame without its length
       */
      initialBytesToStrip: 4,
    })
  }

  /**
   * Counts a new untrusted connection, false if overall or per host limits are full
   * @param address the peer's IP, or empty for Unix sockets
   */
  public enter(address: string): boolean {
    if (this.strangers >= this.limit) return false
    if (address !== '') {
      const group = Admission.groupOf(address)
      const count = this.perAddress.get(group) ?? 0
      if (count >= this.perAddressMax) return false

      this.perAddress.set(group, count + 1)
    }

    this.strangers += 1
    return true
  }

  /**
   * Stops counting an untrusted connection
   * @param address the peer's IP, same as enter saw
   */
  public leave(address: string): void {
    this.strangers -= 1
    if (address === '') return

    const group = Admission.groupOf(address)
    const left = (this.perAddress.get(group) ?? 1) - 1
    if (left <= 0) this.perAddress.delete(group)
    else this.perAddress.set(group, left)
  }

  /**
   * Lets full sized frames through on a trusted connection
   * @param pipeline the connection's handlers
   */
  public widen(pipeline: Pipeline): void {
    pipeline.replace('frames', 'frames', LinkGate.frames(this.frameLimit))
  }
}
