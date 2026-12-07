import { Cluster } from '../../../src/cluster/index.ts'

Cluster.onStop(async (): Promise<void> => {
  await Bun.sleep(20)
  console.log('stopped')
})
Cluster.ready()

setInterval((): void => {
  console.log('alive')
}, 1000)
console.log('alive')
