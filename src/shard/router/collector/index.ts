/**
 * Handles a scatter request on one shard
 * @param data request payload
 * @param from shard that sent the scatter call
 */
export type ScatterHandler<T = unknown, R = unknown> = (
  data: T,
  from: number,
) => R | Promise<R>
