/**
 * Receives a fire-and-forget key-routed message
 * @param data message payload
 * @param from shard that sent the message
 * @param key string form of the routed key
 */
export type RouteListener<T = unknown> = (
  data: T,
  from: number,
  key: string,
) => void
