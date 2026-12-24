/**
 * Error on its way to another thread
 */
export type ThreadFault = {
  /**
   * What went wrong
   */
  readonly message: string

  /**
   * System error code, or null
   */
  readonly code: string | null
}

/**
 * Carries errors between threads
 * @class
 */
export class ThreadError {
  /**
   * The one everybody uses
   */
  public static readonly shared: ThreadError = new ThreadError()

  /**
   * Kept private, use ThreadError.shared
   */
  private constructor() {
    return
  }

  /**
   * Turns an error into something that can be sent
   * @param error what went wrong
   */
  public describe(error: unknown): ThreadFault {
    const code =
      typeof error === 'object' && error !== null && 'code' in error
        ? error.code
        : null

    return {
      /**
       * What went wrong
       */
      message: error instanceof Error ? error.message : String(error),
      /**
       * System error code, or null
       */
      code: typeof code === 'string' ? code : null,
    }
  }

  /**
   * Turns it back into an error
   * @param fault what was sent
   */
  public revive(fault: ThreadFault): Error {
    return Object.assign(
      new Error(fault.message),
      fault.code === null ? {} : { code: fault.code },
    )
  }

  /**
   * Text for a record, empty without an error
   * @param error what went wrong, if anything
   */
  public encode(error: Error | null | undefined): string {
    return error === null || error === undefined
      ? ''
      : JSON.stringify(this.describe(error))
  }

  /**
   * Error from a record, or null
   * @param text from encode()
   */
  public decode(text: string): Error | null {
    return text === '' ? null : this.revive(JSON.parse(text) as ThreadFault)
  }
}
