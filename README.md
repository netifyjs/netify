<img alt="Netify. Raw sockets, zero boilerplate." src=".github/assets/banner.png" />

<p align="center">
  <a href="https://netifyjs.dev">Website</a> ·
  <a href="https://netifyjs.dev/guide/introduction">Docs</a> ·
  <a href="https://netifyjs.dev/scaling/performance">Benchmarks</a> ·
  <a href="LICENSE">MIT licence</a>
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/@netifyjs/netify"><img alt="npm" src="https://img.shields.io/npm/v/@netifyjs/netify?color=000&labelColor=000" /></a>
  <img alt="Bun 1.4.4 or newer" src="https://img.shields.io/badge/bun-%E2%89%A51.4.4-000?labelColor=000" />
  <img alt="Node.js 22.15 or newer" src="https://img.shields.io/badge/node-%E2%89%A522.15-000?labelColor=000" />
  <a href="LICENSE"><img alt="MIT licence" src="https://img.shields.io/badge/licence-MIT-000?labelColor=000" /></a>
</p>

Netify is a networking framework for Bun and Node.js, modelled on Netty. You build servers and clients out of channels, pipelines, handlers and codecs, and the same handler runs over TCP, UDP, reliable UDP or WebSocket. It's built for game servers and anything else that keeps a lot of connections open.

## Install

```sh
bun add @netifyjs/netify
```

Needs Bun 1.4.4 or Node.js 22.15, or newer. No runtime dependencies.

## Example

A line-based echo server and a client that talks to it.

```ts
import {
  Bootstrap,
  InboundHandlerAdapter,
  LineBasedFrameDecoder,
  ServerBootstrap,
  StringDecoder,
  StringEncoder,
  type Channel,
  type HandlerContext,
} from '@netifyjs/netify'

class Echo extends InboundHandlerAdapter<string> {
  public override channelRead(context: HandlerContext, line: string): void {
    context.writeAndFlush(`${line}\n`)
  }
}

class Print extends InboundHandlerAdapter<string> {
  public override channelRead(context: HandlerContext, line: string): void {
    console.log(line)
  }
}

const lines = (channel: Channel): void => {
  channel.pipeline
    .addLast<LineBasedFrameDecoder>(
      'lines',
      new LineBasedFrameDecoder({ maxLength: 512 }),
    )
    .addLast<StringDecoder>('decoder', new StringDecoder())
    .addLast<StringEncoder>('encoder', new StringEncoder())
}

await new ServerBootstrap()
  .childHandler((channel: Channel): void => {
    lines(channel)
    channel.pipeline.addLast<Echo>('echo', new Echo())
  })
  .bind({ port: 7000 })

const client = await new Bootstrap()
  .handler((channel: Channel): void => {
    lines(channel)
    channel.pipeline.addLast<Print>('print', new Print())
  })
  .connect({ hostname: '127.0.0.1', port: 7000 })

client.writeAndFlush('hello\n')
```

## Benchmarks

One core, 64-byte messages, Ryzen 7 7800X3D. Method and full results are on the [benchmarks page](https://netifyjs.dev/scaling/performance).

| Test                                | Netify      | Compared with                                      |
| ----------------------------------- | ----------- | -------------------------------------------------- |
| TCP echo, length-framed             | 5.59M msg/s | Netty 2.45M, `node:net` 4.57M, `Bun.listen` 6.37M  |
| UDP echo                            | 315k msg/s  | `node:dgram` 223k, `Bun.udpSocket` 323k            |
| WebSocket echo                      | 1.66M msg/s | `ws` 1.69M, uWebSockets.js 1.50M                   |
| WebSocket broadcast to 1000 clients | 5.60M msg/s | uWebSockets.js 5.73M, `ws` 320k                    |
| HTTP plaintext, pipelined           | 1.28M req/s | `Bun.serve` 226k, `node:http` 184k                 |
| TCP echo on 4 cores                 | 18.0M msg/s | Netty 8.92M, `node:net` 15.0M, `Bun.listen` 20.3M  |

## Docs

- [Introduction](https://netifyjs.dev/guide/introduction)
- [Your first server](https://netifyjs.dev/guide/first-server)
- [Transports](https://netifyjs.dev/transports/tcp)
- [Scaling](https://netifyjs.dev/scaling/clustering)
- [API reference](https://netifyjs.dev/reference/api)

## Licence

[MIT](LICENSE) © 2019-present Sxip
