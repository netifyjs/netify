import { WorkerService } from '../../../src/worker/index.ts'

/**
 * Squares numbers after a random pause, so jobs finish out of order
 * @param input number to square, negatives fail and zero ends the thread
 */
const square = async (input: number): Promise<number> => {
  if (input < 0) throw new Error('Input is negative')
  if (input === 0) process.exit(1)

  await Bun.sleep(Math.random() * 10)
  return input * input
}

new WorkerService<number, number>(square).listen()
