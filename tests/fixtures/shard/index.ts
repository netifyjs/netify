import { Cluster } from '../../../src/cluster/index.ts'
import { ShardLink } from '../../../src/shard/index.ts'

const link = await ShardLink.open({ timeout: 2000 })
let heard = 'nothing'

link
  .handle(
    'whoami',
    (data: unknown, from: number): string =>
      `shard ${String(link.id)} for ${String(from)} ${String(data)}`,
  )
  .handle('fail', (): never => {
    throw new Error('Nope')
  })
  .on('ping', (data: unknown, from: number): void => {
    heard = `${String(data)} from ${String(from)}`
  })

/**
 * Runs one command and answers in a line
 * @param line command and argument, split by a space
 */
const run = async (line: string): Promise<string> => {
  const [command = '', argument = ''] = line.split(' ')

  try {
    switch (command) {
      case 'request':
        return await link.request<string>(Number(argument), 'whoami', 'hi')
      case 'fail':
        return await link.request<string>(Number(argument), 'fail', null)
      case 'missing':
        return await link.request<string>(Number(argument), 'missing', null)
      case 'broadcast':
        link.broadcast('ping', 'hello')
        return 'sent'
      case 'heard':
        return heard
      case 'handoff':
        return link.handoffs.start(Number(argument), { name: 'ana', level: 7 })
      case 'claim':
        return JSON.stringify(await link.handoffs.claim<object>(argument))
      default:
        return 'unknown'
    }
  } catch (error) {
    return `error ${error instanceof Error ? error.message : 'unknown'}`
  }
}

const listener = Bun.listen({
  hostname: '127.0.0.1',
  port: Number(Bun.env['PORT']) + link.id,
  socket: {
    /**
     * Answers each command on its own line
     */
    data: (socket, bytes: Uint8Array): void => {
      void run(new TextDecoder().decode(bytes).trim()).then(
        (answer: string): void => {
          socket.write(`${answer}\n`)
        },
      )
    },
  },
})

Cluster.ready()
Cluster.onStop(async (): Promise<void> => {
  listener.stop(true)
  await link.close()
})
