import { appendFileSync, readFileSync } from 'node:fs'

import { Cluster } from '../../../src/cluster/index.ts'

const starts = Bun.env['STARTS'] ?? ''
const crashes = Number(Bun.env['CRASHES'])

appendFileSync(starts, 'start\n')
if (readFileSync(starts, 'utf8').split('\n').length - 1 <= crashes) {
  process.exit(1)
}

Cluster.ready()
setInterval((): void => undefined, 1000)
