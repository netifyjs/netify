import { registerHooks } from 'node:module'

import { TestLoader } from './loader/index.ts'
import { TestWebSocket } from './websocket/index.ts'

const loader = new TestLoader()
registerHooks({ resolve: loader.resolve, load: loader.load })
process.env['NODE_OPTIONS'] =
  `--disable-warning=ExperimentalWarning --import ${import.meta.url}`
globalThis.WebSocket = TestWebSocket as unknown as typeof WebSocket
