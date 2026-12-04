<img alt="Netify. Netty's design at Bun's speed." src=".github/assets/banner.png" />

<p align="center">
  <a href="https://netifyjs.dev">Website</a> ·
  <a href="https://netifyjs.dev/guide/introduction">Docs</a> ·
  <a href="https://netifyjs.dev/scaling/performance">Benchmarks</a> ·
  <a href="LICENSE">MIT licence</a>
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/@netifyjs/netify"><img alt="npm" src="https://img.shields.io/npm/v/@netifyjs/netify?color=000&labelColor=000" /></a>
  <img alt="Bun 1.2 or newer" src="https://img.shields.io/badge/bun-%E2%89%A51.2-000?labelColor=000" />
  <a href="LICENSE"><img alt="MIT licence" src="https://img.shields.io/badge/licence-MIT-000?labelColor=000" /></a>
</p>

Netify is a networking framework for Bun, modelled on Netty. You build servers and clients out of channels, pipelines, handlers and codecs, and the same handler runs over TCP, UDP, reliable UDP or WebSocket. It's built for game servers and anything else that keeps a lot of connections open.

> Netify is in alpha. The API can still change before 1.0.

## Install

```sh
bun add @netifyjs/netify
```

Needs Bun 1.2 or newer. No runtime dependencies.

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
    context.writeAndFlushSync(`${line}\n`)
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

await client.writeAndFlush('hello\n')
```

## Benchmarks

One core, 64-byte messages, Ryzen 7 7800X3D. Method and full results are on the [benchmarks page](https://netifyjs.dev/scaling/performance).

| Test                                  | Netify       | Compared with                                         |
| ------------------------------------- | ------------ | ----------------------------------------------------- |
| TCP echo, length-framed               | 4.17M msg/s  | Netty 2.45M, `node:net` 4.17M, `Bun.listen` 5.37M     |
| UDP echo                              | 246k msg/s   | `node:dgram` 184k, `Bun.udpSocket` 248k               |
| WebSocket echo                        | 1.34M msg/s  | `ws` 1.33M, uWebSockets.js 1.34M                      |
| WebSocket broadcast to 1000 clients   | 4.36M msg/s  | uWebSockets.js 4.38M, `ws` 230k                       |
| HTTP plaintext, pipelined             | 481k req/s   | `Bun.serve` 180k, `node:http` 186k                    |
| TCP echo on 4 cores                   | 14.2M msg/s  | Netty 8.92M, `node:net` 14.0M, `Bun.listen` 17.9M     |

## Docs

- [Introduction](https://netifyjs.dev/guide/introduction)
- [Your first server](https://netifyjs.dev/guide/first-server)
- [Transports](https://netifyjs.dev/transports/tcp)
- [Scaling](https://netifyjs.dev/scaling/clustering)
- [API reference](https://netifyjs.dev/reference/api)

## Licence

[MIT](LICENSE) © 2019-present Sxip
