/**
 * Thrown for a request to a topic nobody answers
 * @class
 */
export class NoHandlerError extends Error {
  /**
   * What a shard sends back for a topic it doesn't know
   */
  public static readonly text: string = 'Topic has no handler'

  /**
   * Carries the same text on every shard
   */
  public constructor() {
    super(NoHandlerError.text)

    this.name = 'NoHandlerError'
  }
}
