import { appendFileSync, readFileSync } from 'node:fs'

import { WorkerGroup } from '../../../src/worker/index.ts'

const journal = Bun.env['JOURNAL'] ?? ''

appendFileSync(journal, 'start\n')
WorkerGroup.onStop((): void => {
  appendFileSync(journal, 'stop\n')
})

if (readFileSync(journal, 'utf8') === 'start\n') {
  setTimeout((): void => {
    throw new Error('Nope')
  }, 20)
}

setInterval((): void => {
  appendFileSync(journal, '')
}, 1000)
