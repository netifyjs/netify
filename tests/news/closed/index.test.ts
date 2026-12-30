import { afterEach, expect, test } from 'bun:test'
import { subscribe, unsubscribe } from 'node:diagnostics_channel'
import { once } from 'node:events'
import { connect } from 'node:net'

import {
  InboundHandlerAdapter,
  type Channel,
  type HandlerContext,
} from '../../../src/channel/index.ts'
import type {
  ClosedConnection,
  ConnectionFault,
  ConnectionSource,
} from '../../../src/inspection/index.ts'
import { MemoryLogger } from '../../fixtures/logger/index.ts'
import { ReliableBootstrap } from '../../../src/reliable/index.ts'
import { StringDecoder } from '../../../src/codec/index.ts'
import { ServerBootstrap } from '../../../src/tcp/index.ts'
import { WebSocketBootstrap } from '../../../src/websocket/index.ts'

const hostname = '127.0.0.1'
const cleanups: (() => unknown)[] = []

afterEach(async (): Promise<void> => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
})

/**
 * Keeps whatever is announced on a channel
 * @param name the channel
 */
const listen = <T>(
  name: string,
  read: (value: T) => T = (value: T): T => value,
): T[] => {
  const heard: T[] = []
  const keep = (value: unknown): void => {
    heard.push(read(value as T))
  }

  subscribe(name, keep)
  cleanups.push((): boolean => unsubscribe(name, keep))
  return heard
}

/**
 * Throws on "throw" and closes on anything else
 * @class
 */
const listenToEnds = (): ClosedConnection[] =>
  listen<ClosedConnection>(
    'netifyjs:close',
    ({ source, cause, code, trace }): ClosedConnection => ({
      source,
      cause,
      code,
      trace,
    }),
  )

class Fragile extends InboundHandlerAdapter {
  /**
   * Reads what to do
   * @param context pipeline slot
   * @param message what came in
   */
  public override channelRead(context: HandlerContext, message: unknown): void {
    if (String(message) === 'throw') throw new Error('Out of cheese')

    this.sendHome(context.channel)
  }

  /**
   * Closes the connection
   * @param channel the connection
   */
  private sendHome(channel: Channel): void {
    void channel.close()
  }
}

const until = async (check: () => boolean): Promise<void> => {
  const end = performance.now() + 4000
  while (!check()) {
    if (performance.now() > end) throw new Error('Timed out')

    await Bun.sleep(5)
  }
}

const setup = (channel: Channel): void => {
  channel.pipeline.addLast<Fragile>('fragile', new Fragile())
}

test('tells who ended a TCP connection and what was thrown on it', async () => {
  const closed = listenToEnds()
  const faults = listen<ConnectionFault>('netifyjs:fault')
  const opened = listen<ConnectionSource>('netifyjs:open')
  const server = await new ServerBootstrap()
    .childOptions({ logger: new MemoryLogger() })
    .childHandler((channel: Channel): void => {
      channel.pipeline.addLast<StringDecoder>('text', new StringDecoder())
      setup(channel)
    })
    .bind({ hostname, port: 0 })
  cleanups.push((): Promise<void> => server.close())

  const leaver = connect(server.port, hostname)
  const kicked = connect(server.port, hostname)
  await until((): boolean => server.connections === 2)

  const probe = server.probe()
  expect(probe.count()).toBe(2)
  leaver.write('throw')
  await until((): boolean => faults.length === 1)
  const [first] = server.channels
  expect(first === undefined ? null : probe.describe(first)).toMatchObject({
    transport: 'tcp',
    totalReceived: 5,
  })
  leaver.destroy()
  await until((): boolean => closed.length === 1)
  kicked.write('bye')
  await once(kicked, 'close')

  expect(faults[0]?.error).toEqual(new Error('Out of cheese'))
  expect(faults[0]?.source).toBe(closed[0]?.source)
  expect(closed.map(({ cause }) => cause)).toEqual(['peer', 'server'])
  expect(new Set(opened)).toEqual(new Set(closed.map(({ source }) => source)))
  expect(closed[0]?.trace).toBeNull()
  expect(closed[1]?.trace).toContain('sendHome')
})

test('tells a lost connection from an error', async () => {
  const closed = listenToEnds()
  const faults = listen<ConnectionFault>('netifyjs:fault')
  const server = await new ServerBootstrap()
    .childHandler((): void => undefined)
    .bind({ hostname, port: 0 })
  cleanups.push((): Promise<void> => server.close())

  const phone = connect(server.port, hostname)
  await until((): boolean => server.connections === 1)
  phone.resetAndDestroy()
  await until((): boolean => closed.length === 1)

  expect(closed[0]).toMatchObject({ cause: 'reset', trace: null })
  expect(faults).toHaveLength(0)
})

for (const threads of [0, 1]) {
  test(`passes on WebSocket close codes with ${String(threads)} threads`, async () => {
    const closed = listenToEnds()
    const server = await new WebSocketBootstrap()
      .options(threads === 0 ? {} : { threads })
      .childHandler(setup)
      .bind({ hostname, port: 0 })
    cleanups.push((): Promise<void> => server.close())

    const leaver = new WebSocket(`ws://${hostname}:${String(server.port)}`)
    await once(leaver, 'open')
    await until((): boolean => server.connections === 1)
    const [channel] = server.channels
    leaver.close(4001)
    await until((): boolean => closed.length > 0)

    expect(closed.map(({ cause, code }) => [cause, code])).toEqual([
      ['peer', 4001],
    ])
    expect(closed[0]?.source).toBe(channel)
  })
}

test('tells who ended a reliable UDP connection', async () => {
  const closed = listenToEnds()
  const server = await new ReliableBootstrap().bind({ hostname, port: 0 })
  const client = await new ReliableBootstrap().connect(
    server.channel.localAddress,
  )
  cleanups.push(
    (): Promise<void> => server.channel.close(),
    (): Promise<void> => client.channel.close(),
  )
  await until((): boolean => server.handler.peers.size === 1)
  const [peer] = [...server.handler.peers.values()]
  client.peer.close()
  await until((): boolean => closed.some(({ source }) => source === peer))

  expect(closed.find(({ source }) => source === peer)?.cause).toBe('peer')
})
