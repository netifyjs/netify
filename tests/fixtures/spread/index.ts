import { WorkerPool } from '../../../src/worker/index.ts'

const pool = new WorkerPool<number, number>({
  script: new URL('../square/index.ts', import.meta.url),
  workers: 1,
})

await pool.run(4)
setInterval((): void => undefined, 1000)
