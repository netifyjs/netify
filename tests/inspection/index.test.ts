import { afterEach, expect, test } from 'bun:test'
import { subscribe, unsubscribe } from 'node:diagnostics_channel'
import { once } from 'node:events'
import { connect, type Socket } from 'node:net'

import { ByteBuf } from '../../src/buffer/index.ts'
import {
  InboundHandlerAdapter,
  type Channel,
  type HandlerContext,
  type Outbound,
} from '../../src/channel/index.ts'
import { ProxyProtocolHandler } from '../../src/codec/proxy/index.ts'
import { TextWebSocketFrame } from '../../src/codec/websocket/index.ts'
import type { ListenerProbe, ProbedBytes } from '../../src/inspection/index.ts'
import { ReliableBootstrap, ReliableMessage } from '../../src/reliable/index.ts'
import { ServerBootstrap } from '../../src/tcp/index.ts'
import { DatagramBootstrap } from '../../src/udp/index.ts'
import {
  WebSocketBootstrap,
  WebSocketChannel,
} from '../../src/websocket/index.ts'

/**
 * Sends everything back
 * @class
 */
class Echo extends InboundHandlerAdapter {
  /**
   * Sends it back
   * @param context pipeline slot
   * @param message what came in
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (message instanceof ByteBuf) context.writeAndFlush(message.retain())
    else if (message instanceof TextWebSocketFrame) {
      context.channel.send(Buffer.from(message.text()))
    } else if (message instanceof ReliableMessage) {
      message.reply(message.content.toString())
    }
  }
}

const cleanups: (() => unknown)[] = []

afterEach(async (): Promise<void> => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
})

const until = async (check: () => boolean): Promise<void> => {
  const end = performance.now() + 4000
  while (!check()) {
    if (performance.now() > end) throw new Error('Timed out')

    await new Promise<void>((resolve: () => void): void => {
      setTimeout(resolve, 5)
    })
  }
}

const dial = async (port: number): Promise<Socket> => {
  const socket = connect(port, '127.0.0.1')
  cleanups.push((): void => {
    socket.destroy()
  })

  await once(socket, 'connect')
  return socket
}

const write = (bytes: readonly ProbedBytes[]): readonly string[] =>
  bytes.map(
    ({ direction, start }): string =>
      `${direction} ${Buffer.from(start).toString()}`,
  )

const outboundOf = (channel: Channel | undefined): Outbound | undefined =>
  channel?.decorate<Outbound>((current: Outbound): Outbound => current)

const setup = (channel: Channel): void => {
  channel.pipeline.addLast<Echo>('echo', new Echo())
}

test('shows who is on a TCP server and what they send', async () => {
  const server = await new ServerBootstrap()
    .options({
      nameOf: (channel: Channel): string | null =>
        channel.bytesRead > 0 ? 'talker' : null,
    })
    .childHandler((channel: Channel): void => {
      channel.pipeline.addLast<ProxyProtocolHandler>(
        'proxy',
        new ProxyProtocolHandler({
          trustedProxies: ['127.0.0.1'],
          optional: true,
        }),
      )
      setup(channel)
    })
    .bind({ hostname: '127.0.0.1', port: 0 })
  cleanups.push((): Promise<void> => server.close())

  const probe = server.probe()
  expect(probe.address).toBe(`127.0.0.1:${String(server.port)}`)
  expect(probe.connections()).toEqual([])

  const [plain, proxied] = [await dial(server.port), await dial(server.port)]
  proxied.write('PROXY TCP4 10.0.0.1 10.0.0.9 5000 7000\r\nhi')
  await Promise.all([
    once(proxied, 'data'),
    until((): boolean => server.connections === 2),
  ])

  const [first, second] = probe.connections()
  expect(first?.read(1)).toMatchObject({
    name: null,
    address: `127.0.0.1:${String(plain.localPort)}`,
    transport: 'tcp',
    received: 0,
    rtt: null,
  })
  expect(second?.read(1)).toMatchObject({
    name: 'talker',
    address: '10.0.0.1:5000',
    received: 42,
    sent: 2,
  })
  expect(second?.read(1)).toMatchObject({ received: 0, totalReceived: 42 })
  expect(second?.handlers()).toEqual([
    { name: 'echo', type: 'Echo', reads: true, writes: false },
  ])

  const [other] = server.probe().connections()
  const untapped = outboundOf(server.channels[0])
  first?.tap()
  other?.tap()
  plain.write('one')
  await once(plain, 'data')
  const reused = Buffer.alloc(1000, 'x')
  server.channels[0]?.send(reused)
  reused.fill('y')
  expect(first?.bytes[0]).toMatchObject({ direction: 'out', size: 1000 })
  expect(first?.bytes[0]?.start[0]).toBe(120)
  expect(first?.bytes[0]?.start.length).toBe(256)
  expect(write(first?.bytes.slice(1) ?? [])).toEqual(['out one', 'in one'])
  expect(first?.handlers().length).toBe(1)
  expect(other?.bytes.length).toBe(3)

  probe.end()
  other?.untap()
  expect(outboundOf(server.channels[0])).toBe(untapped)
  expect(server.channels[0]?.pipeline.names()).toEqual(['echo'])
  await once(plain, 'data')
  plain.write('two')
  expect(String((await once(plain, 'data'))[0])).toBe('two')
  expect(first?.bytes).toEqual([])

  plain.destroy()
  await until((): boolean => server.connections === 1)
  expect(probe.connections().length).toBe(1)
})

test('shows WebSocket and UDP connections the same way', async () => {
  const sockets = await new WebSocketBootstrap()
    .childHandler(setup)
    .bind({ hostname: '127.0.0.1', port: 0 })
  const peers = await new ReliableBootstrap()
    .handler(setup)
    .bind({ hostname: '127.0.0.1', port: 0 })
  cleanups.push(
    (): Promise<void> => sockets.close(),
    (): Promise<void> => peers.channel.close(),
  )

  const socket = new WebSocket(`ws://127.0.0.1:${String(sockets.port)}`)
  await once(socket, 'open')
  const { peer, channel } = await new ReliableBootstrap().connect(
    peers.channel.localAddress,
  )
  cleanups.push((): Promise<void> => channel.close())
  await until((): boolean => peers.handler.peers.size === 1)

  const [ws] = sockets.probe().connections()
  const listener = peers.channel.probe()
  const [udp] = listener.connections()
  expect(listener.transport).toBe('udp')
  ws?.tap()
  udp?.tap()
  socket.send('hey')
  peer.send(0, 'hey')
  await until((): boolean => ws?.bytes.length === 2)
  await until((): boolean => udp?.bytes.length === 2)

  expect(write(ws?.bytes ?? [])).toEqual(['out hey', 'in hey'])
  expect(write(udp?.bytes ?? [])).toEqual(['out hey', 'in hey'])
  expect(ws?.read(1).transport).toBe('websocket')
  expect(udp?.read(1).rtt).toBeGreaterThanOrEqual(0)
  expect(udp?.handlers().map(({ name }): string => name)).toEqual([
    'reliable',
    'echo',
  ])

  udp?.untap()
  expect(peers.channel.pipeline.names()).toEqual(['reliable', 'echo'])
  udp?.tap()
  peer.close()
  await until((): boolean => listener.connections().length === 0)
  expect(peers.channel.pipeline.names()).toEqual(['reliable', 'echo'])
  socket.close()
})

test('tells tools about servers', async () => {
  const heard: unknown[] = []
  const hear = (server: unknown): void => {
    heard.push(server)
  }

  subscribe('netifyjs:listener', hear)
  cleanups.push((): boolean => unsubscribe('netifyjs:listener', hear))

  const address = { hostname: '127.0.0.1', port: 0 }
  const tcp = await new ServerBootstrap().childHandler(setup).bind(address)
  const ws = await new WebSocketBootstrap().childHandler(setup).bind(address)
  const udp = await new DatagramBootstrap().handler(setup).bind(address)
  const reliable = await new ReliableBootstrap().bind(address)
  const client = await new ReliableBootstrap().connect(
    reliable.channel.localAddress,
  )
  cleanups.push(
    (): Promise<void> => tcp.close(),
    (): Promise<void> => ws.close(),
    (): Promise<void> => udp.close(),
    (): Promise<void> => reliable.channel.close(),
    (): Promise<void> => client.channel.close(),
  )

  expect(heard).toEqual([tcp, ws, udp, reliable.channel])
  const probe: ListenerProbe<Channel> | null =
    udp.probe() as ListenerProbe<Channel>
  expect(probe.connections()[0]?.source).toBe(udp)
})

test('counts what comes from topics', async () => {
  const server = await new WebSocketBootstrap()
    .childHandler((channel: Channel): void => {
      if (channel instanceof WebSocketChannel) channel.subscribe('all')
    })
    .bind({ hostname: '127.0.0.1', port: 0 })
  cleanups.push((): Promise<void> => server.close())

  const probe = server.probe()
  for (const count of [1, 2]) {
    const socket = new WebSocket(`ws://127.0.0.1:${String(server.port)}`)
    cleanups.push((): void => {
      socket.close()
    })
    await until((): boolean => server.connections === count)
  }

  const [first, second] = probe.connections()
  const sent = (): (number | undefined)[] => [
    first?.read(1).sent,
    second?.read(1).sent,
  ]

  first?.tap()
  server.publish('all', 'héllo')
  server.publish('nobody', 'hello')
  expect(sent()).toEqual([6, 6])
  const [channel] = server.channels
  if (channel instanceof WebSocketChannel) channel.publish('all', 'psst')
  expect(sent()).toEqual([0, 4])
  expect(write(first?.bytes ?? [])).toEqual(['out héllo'])
  expect(second?.read(1).totalSent).toBe(10)

  probe.end()
  server.publish('all', 'more')
  expect(first?.bytes).toEqual([])
  expect(sent()).toEqual([0, 0])
})
