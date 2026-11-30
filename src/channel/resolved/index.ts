/**
 * Shared already-settled promise for work that finished synchronously
 */
export const resolved: Promise<void> = Promise.resolve()

/**
 * Turns a handler's result into a promise
 * @param result a plain value or a thenable
 */
export const adopt = (result: unknown): Promise<void> =>
  Promise.resolve<unknown>(result).then<undefined>((): undefined => undefined)

/**
 * Null if there's nothing left to await, otherwise the promise itself
 * @param result what a handler returned
 */
export const pending = (result: void | Promise<void>): Promise<void> | null => {
  if (result === undefined || result === resolved) return null

  return result instanceof Promise ? result : adopt(result)
}

/**
 * Promises we've already attached a catch to
 */
const guarded = new WeakSet<Promise<void>>()

/**
 * Last promise we protected, checked first to skip the WeakSet lookup
 */
const recent: { promise: Promise<void> | null } = { promise: resolved }

/**
 * Swallows rejections nobody's listening for
 * @param promise one the caller might never await
 */
export const protect = (promise: Promise<void>): Promise<void> => {
  if (promise === recent.promise || guarded.has(promise)) return promise

  recent.promise = promise
  guarded.add(promise)
  void promise.catch((): undefined => undefined)
  return promise
}
