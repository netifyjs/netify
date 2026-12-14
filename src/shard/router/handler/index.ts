/**
 * Handles a key-routed request on the owning shard
 * @param data request payload
 * @param from shard that sent the request
 * @param key string form of the routed key
 */
export type RouteHandler<T = unknown, R = unknown> = (
  data: T,
  from: number,
  key: string,
) => R | Promise<R>
