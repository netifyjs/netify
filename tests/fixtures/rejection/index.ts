/**
 * Waits for a promise that should fail and hands back the error
 * @param promise expected to reject with an Error
 */
export const caught = async (promise: Promise<unknown>): Promise<Error> => {
  try {
    await promise
  } catch (error) {
    if (error instanceof Error) return error
    throw new Error('Rejection is not an error', { cause: error })
  }

  throw new Error('Promise did not reject')
}
