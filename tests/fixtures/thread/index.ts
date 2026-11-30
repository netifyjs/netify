import { ServerBootstrap } from '../../../src/bootstrap/index.ts'
import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  InboundHandlerAdapter,
  type Channel,
  type HandlerContext,
} from '../../../src/channel/index.ts'
import { Cluster } from '../../../src/cluster/index.ts'
import { WorkerGroup } from '../../../src/worker/index.ts'

const counter = new Int32Array(await WorkerGroup.shared())

/**
 * Counts each connection in shared memory and says which thread took it
 * @class
 */
class Greeter extends InboundHandlerAdapter {
  /**
   * Bumps the shared counter and greets
   * @param context where to write the greeting
   */
  public override channelActive(context: HandlerContext): Promise<void> {
    Atomics.add(counter, 0, 1)
    return context.writeAndFlush(
      ByteBuf.fromString(`thread ${String(Cluster.workerId)}\n`),
    )
  }
}

await new ServerBootstrap()
  .options({ reusePort: true })
  .childHandler((channel: Channel): void => {
    channel.pipeline.addLast<Greeter>('greeter', new Greeter())
  })
  .bind({ hostname: '127.0.0.1', port: Number(Bun.env['PORT']) })
