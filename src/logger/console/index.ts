import type { Logger } from '../contract/index.ts'
import type { LogFields } from '../fields/index.ts'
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

/**
 * Fallback logger for setups without pino
 * @class
 */
export class ConsoleLogger implements Logger {
  /**
   * Rank of each level, quietest first
   */
  private static readonly ranks: Readonly<Record<LogLevel, number>> = {
    debug: 0,
    info: 1,
    warn: 2,
    silent: 3,
  }

  /**
   * Whether debug lines get printed
   */
  private readonly debugging: boolean

  /**
   * Whether warnings get printed
   */
  private readonly warning: boolean

  /**
   * @param options lowest level printed
   */
  public constructor(options: ConsoleLoggerOptions = {}) {
    const rank = ConsoleLogger.ranks[options.level ?? 'info']

    this.debugging = rank <= ConsoleLogger.ranks.debug
    this.warning = rank <= ConsoleLogger.ranks.warn
  }

  /**
   * Goes to console.debug
   * @param fields printed after the message
   * @param message printed first
   */
  public debug(fields: LogFields, message: string): void {
    if (!this.debugging) return

    console.debug(message, fields)
  }

  /**
   * Goes to console.warn
   * @param fields printed after the message
   * @param message printed first
   */
  public warn(fields: LogFields, message: string): void {
    if (!this.warning) return

    console.warn(message, fields)
  }
}
