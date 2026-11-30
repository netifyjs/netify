import { ServerBootstrap } from '../../../src/bootstrap/index.ts'
import { ByteBuf } from '../../../src/buffer/index.ts'
import {
  InboundHandlerAdapter,
  type Channel,
  type HandlerContext,
} from '../../../src/channel/index.ts'
import { Cluster } from '../../../src/cluster/index.ts'

/**
 * Tells each new client which worker answered
 * @class
 */
class Greeter extends InboundHandlerAdapter {
  /**
   * Sends the worker id as soon as the client connects
   * @param context used to send the greeting
   */
  public override channelActive(context: HandlerContext): Promise<void> {
    return context.writeAndFlush(
      ByteBuf.fromString(`worker ${String(Cluster.workerId)}\n`),
    )
  }
}

const port = Number(Bun.env['PORT'])

await new ServerBootstrap()
  .childHandler((channel: Channel): void => {
    channel.pipeline.addLast<Greeter>('greeter', new Greeter())
  })
  .options({ reusePort: true })
  .bind({ hostname: '127.0.0.1', port })
