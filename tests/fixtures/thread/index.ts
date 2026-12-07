import { ServerBootstrap } from '../../../src/bootstrap/index.ts'
import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  InboundHandlerAdapter,
  type Channel,
  type HandlerContext,
} from '../../../src/channel/index.ts'
import { Cluster } from '../../../src/cluster/index.ts'
import { ShardLink } from '../../../src/shard/index.ts'
import { WorkerGroup } from '../../../src/worker/index.ts'

const counter = new Int32Array(await WorkerGroup.shared())
const link = await ShardLink.open()
link.handle('name', (): number => link.id)

/**
 * Counts each connection in shared memory and names its thread and neighbour
 * @class
 */
class Greeter extends InboundHandlerAdapter {
  /**
   * Asks the next thread for its name, then bumps the shared counter and greets
   * @param context where to write the greeting
   */
  public override async channelActive(context: HandlerContext): Promise<void> {
    const neighbour = await link
      .request<number>((link.id + 1) % link.members.length, 'name', null)
      .catch((): null => null)
    if (neighbour === null) {
      await context.close()
      return
    }

    Atomics.add(counter, 0, 1)
    context.writeAndFlush(
      ByteBuf.fromString(
        `thread ${String(Cluster.workerId)} near ${String(neighbour)}\n`,
      ),
    )
  }
}

await new ServerBootstrap()
  .options({ reusePort: true })
  .childHandler((channel: Channel): void => {
    channel.pipeline.addLast<Greeter>('greeter', new Greeter())
  })
  .bind({ hostname: '127.0.0.1', port: Number(Bun.env['PORT']) })
