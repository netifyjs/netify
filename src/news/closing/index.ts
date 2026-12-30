import type {
  CloseCause,
  ClosedConnection,
} from '../../inspection/closed/index.ts'
import type { ConnectionSource } from '../../inspection/connection/index.ts'

/**
 * What subscribers hear about a connection that's ending
 * @class
 */
export class ClosingNotice implements ClosedConnection {
  /**
   * Most lines of a stack
   */
  private static readonly depth: number = 30

  /**
   * The connection
   */
  public readonly source: ConnectionSource

  /**
   * Who ended it, or what did
   */
  public readonly cause: CloseCause

  /**
   * WebSocket close code, or null
   */
  public readonly code: number | null

  /**
   * Function the stack starts under
   */
  private readonly origin: (...values: never[]) => unknown

  /**
   * @param source the connection
   * @param cause who ended it, or what did
   * @param code WebSocket close code, or null
   * @param origin function the stack starts under
   */
  public constructor(
    source: ConnectionSource,
    cause: CloseCause,
    code: number | null,
    origin: (...values: never[]) => unknown,
  ) {
    this.source = source
    this.cause = cause
    this.code = code
    this.origin = origin
  }

  /**
   * Stack of the code that's closing it, or null
   */
  public get trace(): string | null {
    if (this.cause !== 'server') return null

    const { stackTraceLimit } = Error
    const holder: { stack?: string } = {}
    Error.stackTraceLimit = ClosingNotice.depth
    Error.captureStackTrace(holder, this.origin)
    Error.stackTraceLimit = stackTraceLimit
    return holder.stack ?? null
  }
}
