import { appendFileSync } from 'node:fs'
import { isMainThread } from 'node:worker_threads'

appendFileSync(
  process.env['PRELOAD_LOG'] ?? '',
  isMainThread ? 'process\n' : 'thread\n',
)
