/**
 * Minimal Redis command client shape used by discovery
 */
export type RuntimeRedisClient = {
  /**
   * Runs one Redis command and resolves with its reply
   * @param command Redis command name
   * @param args command arguments
   */
  send(command: string, args: string[]): Promise<unknown>
}
