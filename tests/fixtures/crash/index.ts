import { appendFileSync } from 'node:fs'

import { Cluster } from '../../../src/cluster/index.ts'

appendFileSync(Bun.env['STARTS'] ?? '', 'start\n')
Cluster.ready()
await Bun.sleep(20)
process.exit(1)
