import type { LogFields } from '../fields/index.ts'

/**
 * Minimal pino-compatible logger contract
 */
export type Logger = {
  /**
   * For noisy stuff like discarded messages
   * @param fields context for the line
   * @param message short human-readable text
   */
  debug(fields: LogFields, message: string): void

  /**
   * For things someone should probably look at
   * @param fields context for the line, often with an err
   * @param message short human-readable text
   */
  warn(fields: LogFields, message: string): void
}
