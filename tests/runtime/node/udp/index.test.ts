import { Socket } from 'node:dgram'
import { afterEach, describe, expect, mock, spyOn, test } from 'bun:test'

import {
  DatagramBootstrap,
  type DatagramChannel,
  DatagramPacket,
} from '../../../../src/udp/index.ts'
import { Runtime } from '../../../../src/runtime/index.ts'
import { MemoryLogger } from '../../../fixtures/logger/index.ts'

const hostname = '127.0.0.1'
const target = { hostname, port: 9 }
const runtime = Runtime.current
const channels: DatagramChannel[] = []

/**
 * Binds a channel on the Node runtime
 */
const bind = async (): Promise<DatagramChannel> => {
  Runtime.use(Runtime.node())
  const channel = await new DatagramBootstrap()
    .options({ logger: new MemoryLogger() })
    .handler((): void => undefined)
    .bind({ hostname })
  channels.push(channel)
  return channel
}

afterEach(async (): Promise<void> => {
  mock.restore()
  Runtime.use(runtime)
  await Promise.all(
    channels
      .splice(0)
      .map((channel: DatagramChannel): Promise<void> => channel.close()),
  )
})

describe('NodeUdpSocketAdapter', (): void => {
  test('keeps each packet as it was when the same array is sent again', async (): Promise<void> => {
    const channel = await bind()
    const handed: unknown[] = []
    spyOn(Socket.prototype, 'send').mockImplementation(
      (payload: unknown, ...rest: unknown[]): void => {
        handed.push(payload)
        const sent = rest.at(-1)
        if (typeof sent === 'function') Reflect.apply(sent, undefined, [null])
      },
    )
    const bytes = new Uint8Array(1)

    for (let index = 1; index <= 5; index++) {
      bytes[0] = index
      channel.write(new DatagramPacket(bytes, target))
      channel.flushNow()
    }

    channel.sendMany(bytes, [target, target])
    bytes[0] = 9

    expect<unknown[]>(
      handed.map((payload: unknown): number | undefined =>
        payload instanceof Uint8Array ? payload[0] : undefined,
      ),
    ).toEqual([1, 2, 3, 4, 5, 5, 5])
  })

  test('holds packets back while the socket is stuck and closes after the last one', async (): Promise<void> => {
    const channel = await bind()
    const done: ((error: Error | null) => void)[] = []
    let stuck = 10 * 1024 * 1024
    spyOn(Socket.prototype, 'getSendQueueSize').mockImplementation(
      (): number => stuck,
    )
    spyOn(Socket.prototype, 'send').mockImplementation(
      (...values: unknown[]): void => {
        const callback = values.at(-1)
        if (typeof callback === 'function') {
          done.push((error: Error | null): void => {
            Reflect.apply(callback, undefined, [error])
          })
        }
      },
    )

    stuck = 0
    channel.write(new DatagramPacket(new Uint8Array(100), target))
    channel.flushNow()
    stuck = 10 * 1024 * 1024
    channel.write(new DatagramPacket(new Uint8Array(100), target))
    channel.flushNow()
    const held = channel.pendingBytes
    stuck = 0
    done[0]?.(null)

    const closed = spyOn(Socket.prototype, 'close')
    void channel.close()
    const early = closed.mock.calls.length
    done[1]?.(null)

    expect<number[]>([early, closed.mock.calls.length]).toEqual([0, 1])
    expect<number>(held).toBe(100)
    expect<number>(done.length).toBe(2)
    expect<number>(channel.pendingBytes).toBe(0)
  })
})
