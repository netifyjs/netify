import type { Channel } from '../../../src/channel/index.ts'
import { Runtime } from '../../../src/runtime/index.ts'
import type {
  RuntimeThread,
  RuntimeThreadOptions,
} from '../../../src/runtime/types/index.ts'
import { Bootstrap, ServerBootstrap } from '../../../src/tcp/index.ts'
import { Collector } from '../collector/index.ts'
import { EchoHandler } from '../handlers/index.ts'
import { type LogEntry, MemoryLogger } from '../logger/index.ts'

const runtime = Runtime.current
const spawn = runtime.spawnThread.bind(runtime)
const script = new URL('../faulty/index.ts', import.meta.url).pathname
runtime.spawnThread = (options: RuntimeThreadOptions): RuntimeThread =>
  spawn({ ...options, script })

const logger = new MemoryLogger()
const server = await new ServerBootstrap()
  .options({ threads: 1 })
  .childOptions({ logger })
  .childHandler((channel: Channel): void => {
    channel.pipeline.addLast<EchoHandler>('echo', new EchoHandler())
  })
  .bind({ port: 0 })
const collector = new Collector()
const client = await new Bootstrap()
  .handler((channel: Channel): void => {
    channel.pipeline.addLast<Collector>('collector', collector)
  })
  .connect({ hostname: '127.0.0.1', port: server.port })

while (logger.entries.length < 2) await Bun.sleep(10)
client.writeAndFlush(new TextEncoder().encode('still here'))

console.log(
  await collector.text(10),
  ...logger.entries
    .map(({ fields }: LogEntry): string => String(fields['err']))
    .sort(),
)
await client.close()
await server.close()
