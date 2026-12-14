import type { LogLevel } from '../level/index.ts'

/**
 * Settings for ConsoleLogger
 */
export type ConsoleLoggerOptions = {
  /**
   * Lowest level printed, info by default
   */
  readonly level?: LogLevel
}
