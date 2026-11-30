/**
 * Extra context attached to a log line, like the channel id
 */
export type LogFields = Record<string, unknown>

/**
 * The bit of pino we use, so a pino instance drops straight in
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

/**
 * Fallback logger for when you haven't plugged in pino
 * @class
 */
export class ConsoleLogger implements Logger {
  /**
   * Goes to console.debug
   * @param fields printed after the message
   * @param message printed first
   */
  public debug(fields: LogFields, message: string): void {
    console.debug(message, fields)
  }

  /**
   * Goes to console.warn
   * @param fields printed after the message
   * @param message printed first
   */
  public warn(fields: LogFields, message: string): void {
    console.warn(message, fields)
  }
}
