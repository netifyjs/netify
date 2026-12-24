import { Runtime } from '../../runtime/index.ts'
import { ThreadEntry } from '../entry/index.ts'

const channel = Runtime.current.workerChannel()
if (channel === null) throw new Error('Not running in a worker thread')

new ThreadEntry(channel).start()
