import type { ConnectionSource } from '../connection/index.ts'

/**
 * Who ended a connection, or what did
 */
export type CloseCause =
  'peer' | 'reset' | 'server' | 'failure' | 'timeout' | 'resends'

/**
 * A connection that ended
 */
export type ClosedConnection = {
  /**
   * The connection
   */
  readonly source: ConnectionSource

  /**
   * Who ended it, or what did
   */
  readonly cause: CloseCause

  /**
   * WebSocket close code, or null
   */
  readonly code: number | null

  /**
   * Stack of the code that's ending it, or null
   */
  readonly trace: string | null
}
