import {
  Runtime,
  type RuntimeWebSocketServer,
} from '../../../src/runtime/index.ts'

const server = await Runtime.current.serveWebSocket<null>({
  hostname: '127.0.0.1',
  port: 0,
  fetch: (
    request: Request,
    owner: RuntimeWebSocketServer<null>,
  ): Response | undefined =>
    owner.upgrade(request, { data: null })
      ? undefined
      : new Response(null, { status: 400 }),
  websocket: {
    maxPayloadLength: 1024,
    idleTimeout: 30,
    backpressureLimit: 1024,
    closeOnBackpressureLimit: true,
    perMessageDeflate: false,
    sendPings: true,
    open: (): void => {
      setTimeout((): void => undefined, 100)
    },
    message: (): void => undefined,
    close: (): void => undefined,
  },
})

const starting = setTimeout((): void => undefined, 5000)
server.unref()
console.log(server.port)
process.once('SIGTERM', (): void => {
  clearTimeout(starting)
})
