import { OutboundHandlerAdapter } from '../../../channel/handler/outbound/index.ts'
import { EncoderError } from '../../error/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'

/**
 * Base for encoders that turn one message into one or more others
 * @class
 */
export abstract class MessageToMessageEncoder<
  I,
  O = unknown,
> extends OutboundHandlerAdapter {
  /**
   * Output array kept between writes, or null
   */
  private spare: O[] | null

  /**
   * Starts with an empty output array
   */
  public constructor() {
    super()

    this.spare = []
  }

  /**
   * Encodes messages it accepts and lets the rest through
   * @param context where the results get written
   * @param message anything heading out
   */
  public override write(
    context: HandlerContext,
    message: unknown,
  ): Promise<void> {
    if (!this.accepts(message)) return context.write(message)

    const out = this.spare ?? []
    this.spare = null
    try {
      const failure = this.fill(context, message, out)
      if (failure !== null) return Promise.reject(failure)

      return MessageToMessageEncoder.send<O>(context, out)
    } finally {
      out.length = 0
      this.spare = out
    }
  }

  /**
   * Encodes and writes without a promise, false for other messages
   * @param context where the results get written
   * @param message anything heading out
   */
  public writeSync(context: HandlerContext, message: unknown): boolean {
    if (!this.accepts(message)) return false

    const out = this.spare ?? []
    this.spare = null
    try {
      const failure = this.fill(context, message, out)
      if (failure !== null) throw failure

      for (const encoded of out) context.writeSync(encoded)
    } finally {
      out.length = 0
      this.spare = out
    }

    return true
  }

  /**
   * Runs encode, returning the error or null
   * @param context handler context
   * @param message one that passed accepts
   * @param out where the results go
   */
  private fill(
    context: HandlerContext,
    message: I,
    out: O[],
  ): EncoderError | null {
    try {
      this.encode(context, message, out)
    } catch (error) {
      return error instanceof EncoderError
        ? error
        : new EncoderError('Encoding failed', { cause: error })
    }

    return out.length === 0 ? new EncoderError('Encoder wrote nothing') : null
  }

  /**
   * Writes every result
   * @param context where the results get written
   * @param out what encode produced
   */
  private static send<O>(
    context: HandlerContext,
    out: readonly O[],
  ): Promise<void> {
    if (out.length === 1) return context.write(out[0])

    return MessageToMessageEncoder.all(
      out.map((encoded: O): Promise<void> => context.write(encoded)),
    )
  }

  /**
   * Settles after every write
   * @param writes one promise per result
   */
  private static async all(writes: Promise<void>[]): Promise<void> {
    await Promise.all<Promise<void>[]>(writes)
  }

  /**
   * Says whether a message is one this encoder should handle
   * @param message the outbound message
   */
  protected abstract accepts(message: unknown): message is I

  /**
   * Must push at least one message or the write fails
   * @param context the handler's context
   * @param message one that passed accepts
   * @param out push the results here
   */
  protected abstract encode(context: HandlerContext, message: I, out: O[]): void
}
