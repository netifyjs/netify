import { existsSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

import { Cluster } from '../../../src/cluster/index.ts'

const folder = Bun.env['FOLDER'] ?? ''

if (existsSync(join(folder, 'broken'))) process.exit(1)

writeFileSync(join(folder, 'pid'), String(process.pid))
Cluster.ready()
Cluster.onStop((): void => {
  clearInterval(alive)
})
const alive = setInterval((): void => {
  writeFileSync(join(folder, 'pid'), String(process.pid))
}, 1000)
