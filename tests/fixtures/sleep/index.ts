import { WorkerService } from '../../../src/worker/index.ts'

/**
 * Sleeps for the requested milliseconds and returns the duration
 * @param input delay in milliseconds
 */
const sleep = async (input: number): Promise<number> => {
  await Bun.sleep(input)
  return input
}

new WorkerService<number, number>(sleep).listen()
