import type { LogFields, Logger } from '../../../src/logger/index.ts'

/**
 * One line the logger caught
 */
export type LogEntry = {
  /**
   * debug or warn
   */
  readonly level: 'debug' | 'warn'

  /**
   * Structured bits logged alongside
   */
  readonly fields: LogFields

  /**
   * Text of the log line
   */
  readonly message: string
}

/**
 * Quiet logger that keeps everything in an array
 * @class
 */
export class MemoryLogger implements Logger {
  /**
   * Everything logged so far, oldest first
   */
  public readonly entries: LogEntry[]

  /**
   * Starts with nothing logged
   */
  public constructor() {
    this.entries = []
  }

  /**
   * Keeps a debug line
   * @param fields extra context
   * @param message what was said
   */
  public debug(fields: LogFields, message: string): void {
    this.entries.push({ level: 'debug', fields, message })
  }

  /**
   * Keeps a warning
   * @param fields extra context
   * @param message what was said
   */
  public warn(fields: LogFields, message: string): void {
    this.entries.push({ level: 'warn', fields, message })
  }
}
