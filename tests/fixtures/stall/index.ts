import { WorkerService } from '../../../src/worker/index.ts'

/**
 * Doubles numbers, but never answers for a negative one
 * @param input number to double
 */
const double = (input: number): Promise<number> => {
  if (input < 0) return new Promise<number>((): void => undefined)

  return Promise.resolve(input * 2)
}

new WorkerService<number, number>(double).listen()
