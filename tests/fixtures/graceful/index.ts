import { ServerBootstrap } from '../../../src/bootstrap/index.ts'

const server = await new ServerBootstrap()
  .childHandler((): void => {
    return
  })
  .bind({ hostname: '127.0.0.1', port: 0 })

await server.shutdownGracefully(5000)
