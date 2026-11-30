import { Cluster } from '../../../src/cluster/index.ts'

Cluster.onStop((): never => {
  throw new Error('Nope')
})

setInterval((): void => {
  console.log('alive')
}, 1000)
console.log('alive')
