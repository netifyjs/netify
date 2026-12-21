import { describe, expect, test } from 'bun:test'

import { ByteBuf } from '../../../src/buffer/index.ts'
import { StreamOutbound } from '../../../src/channel/index.ts'
import { FakeTransport } from '../../fixtures/transport/index.ts'

/**
 * Fake socket that takes ranges straight from the staging slab
 * @class
 */
class RangeTransport extends FakeTransport {
  /**
   * Takes part of a buffer
   * @param bytes the whole buffer
   * @param offset where the part starts
   * @param length bytes in the part
   */
  public writeRange(bytes: Uint8Array, offset: number, length: number): number {
    return this.write(bytes.subarray(offset, offset + length))
  }
}

/**
 * Outbound side with roomy limits on a fake socket
 * @param transport where its bytes go
 */
const createBuffer = (transport: FakeTransport): StreamOutbound =>
  new StreamOutbound(
    transport,
    {
      /**
       * Never trips in these tests
       */
      highWaterMark: 1024 * 1024,
      /**
       * Writable again below this
       */
      lowWaterMark: 512 * 1024,
      /**
       * Writes past this get refused
       */
      maxPendingBytes: 4 * 1024 * 1024,
      /**
       * Sends at the end of the turn
       */
      flushDelay: 0,
    },
    {
      /**
       * Nothing to tell
       */
      writability: (): void => undefined,
      /**
       * Nothing should fail here
       * @param error what went wrong
       */
      failed: (error: Error): void => {
        throw error
      },
    },
  )

/**
 * Copies bytes in through a reservation, hands back the offset it got
 * @param buffer where they go
 * @param bytes what to stage
 */
const stage = (buffer: StreamOutbound, bytes: number[]): number => {
  const offset = buffer.reserve(bytes.length)

  buffer.stagingBuffer.set(bytes, offset)
  buffer.commit()
  return offset
}

/**
 * Flushes and lets the end of turn send run
 * @param buffer what to flush
 */
const flush = async (buffer: StreamOutbound): Promise<void> => {
  buffer.flush()
  await Bun.sleep(0)
}

describe('StreamOutbound', (): void => {
  test.each<[string, () => FakeTransport]>([
    ['range writes', (): FakeTransport => new RangeTransport(3)],
    ['plain writes', (): FakeTransport => new FakeTransport(3)],
  ])(
    'keeps bytes a slow socket is holding while others reuse the slab with %s',
    async (_: string, slowTransport: () => FakeTransport): Promise<void> => {
      const slow = slowTransport()
      const fast = new RangeTransport()
      const held = createBuffer(slow)
      const busy = createBuffer(fast)

      stage(held, [1, 2, 3, 4, 5, 6])
      await flush(held)
      for (let round = 0; round < 3; round++) {
        stage(busy, [9, 9, 9, 9, 9, 9, 9, 9])
        await flush(busy)
      }

      slow.budget = Number.POSITIVE_INFINITY
      held.drain()

      expect<number[]>(slow.written()).toEqual([1, 2, 3, 4, 5, 6])
      expect<number>(fast.written().length).toBe(24)
      expect<number>(held.pendingBytes).toBe(0)
    },
  )

  test('keeps interleaved writes from different channels apart', async (): Promise<void> => {
    const first = new RangeTransport()
    const second = new FakeTransport()
    const left = createBuffer(first)
    const right = createBuffer(second)

    stage(left, [1])
    stage(right, [2])
    stage(left, [3, 3])
    stage(right, [4])
    await Promise.all([flush(left), flush(right)])

    expect<number[]>(first.written()).toEqual([1, 3, 3])
    expect<number[]>(second.written()).toEqual([2, 4])
    expect<number>(first.writes).toBe(1)
  })

  test('keeps interleaved bytes intact as a channel outgrows its own slab', async (): Promise<void> => {
    const slow = new RangeTransport(100)
    const other = new RangeTransport()
    const held = createBuffer(slow)
    const busy = createBuffer(other)
    const expected: number[] = []

    for (let round = 0; round < 300; round++) {
      const bytes = Array.from(
        { length: 40 },
        (_: unknown, index: number): number => (round + index) % 256,
      )
      expected.push(...bytes)
      stage(held, bytes)
      stage(busy, [7])
    }

    await Promise.all([flush(held), flush(busy)])
    slow.budget = Number.POSITIVE_INFINITY
    held.drain()

    expect<number[]>(slow.written()).toEqual(expected)
    expect<number[]>(other.written()).toEqual(new Array<number>(300).fill(7))
  })

  test('copies a channel that stays stalled out of the shared slab and stages the rest alone', async (): Promise<void> => {
    const stuck = new FakeTransport(1)
    const blocked = createBuffer(stuck)
    const echo = createBuffer(new RangeTransport())

    stage(blocked, [5, 5])
    await flush(blocked)
    await Bun.sleep(250)
    const freed = stage(echo, [1])
    await flush(echo)
    stage(blocked, [6])
    blocked.flush()
    const still = stage(echo, [1])
    await flush(echo)
    stuck.budget = Number.POSITIVE_INFINITY
    blocked.drain()

    expect<number[]>([freed, still]).toEqual([0, 0])
    expect<number[]>(stuck.written()).toEqual([5, 5, 6])
    expect<number>(blocked.pendingBytes).toBe(0)
  })

  test('copies a buffer lent during a read once it outlives the read', async (): Promise<void> => {
    const stuck = new FakeTransport(0)
    const buffer = createBuffer(stuck)
    const source = ByteBuf.wrap(new Uint8Array(8192).fill(1))

    buffer.reading(true)
    buffer.write(source)
    buffer.flush()
    buffer.reading(false)
    source.array.fill(2)
    stuck.budget = Number.POSITIVE_INFINITY
    buffer.drain()
    await Bun.sleep(0)

    expect<number>(stuck.written().length).toBe(8192)
    expect<boolean>(
      stuck.written().every((byte: number): boolean => byte === 1),
    ).toBe(true)
  })

  test('sends slices of a read that follow on straight from its bytes', (): void => {
    const sources: Uint8Array[] = []
    const transport = new RangeTransport()
    transport.writeRange = (
      bytes: Uint8Array,
      offset: number,
      length: number,
    ): number => {
      sources.push(bytes)
      return transport.write(bytes.subarray(offset, offset + length))
    }
    const buffer = createBuffer(transport)
    const read = ByteBuf.wrap(Uint8Array.of(1, 2, 3, 4, 5, 6))

    buffer.reading(true)
    buffer.write(read.slice(0, 2))
    buffer.write(read.slice(2, 4))
    buffer.flush()
    buffer.reading(false)

    expect<number[]>(transport.written()).toEqual([1, 2, 3, 4, 5, 6])
    expect<number>(transport.writes).toBe(1)
    expect<Uint8Array | undefined>(sources[0]).toBe(read.array)
  })

  test('gathers two borrowed ranges from distinct arrays into one write and survives partial drains', (): void => {
    const first = Uint8Array.of(10, 11, 12, 13)
    const second = Uint8Array.of(20, 21, 22, 23, 24, 25)
    const transport = new RangeTransport()
    const buffer = createBuffer(transport)

    buffer.reading(true)
    buffer.writeBorrowedRange(first, 1, 2)
    buffer.writeBorrowedRange(second, 0, 3)
    buffer.writeBorrowedRange(second, 3, 3)
    buffer.flush()
    buffer.reading(false)

    expect<number[]>(transport.written()).toEqual([
      11, 12, 20, 21, 22, 23, 24, 25,
    ])
    expect<number>(transport.writes).toBe(1)
    expect<number>(buffer.pendingBytes).toBe(0)

    for (const budget of [1, 4]) {
      const slow = new RangeTransport(budget)
      const partial = createBuffer(slow)
      const left = Uint8Array.of(1, 2, 3)
      const right = Uint8Array.of(4, 5, 6, 7)

      partial.reading(true)
      partial.writeBorrowedRange(left, 0, 3)
      partial.writeBorrowedRange(right, 0, 4)
      partial.flush()
      partial.reading(false)

      left.fill(99)
      right.fill(88)
      slow.budget = Number.POSITIVE_INFINITY
      partial.drain()

      expect<number[]>(slow.written()).toEqual([1, 2, 3, 4, 5, 6, 7])
      expect<number>(partial.pendingBytes).toBe(0)
    }

    const thirdTransport = new RangeTransport()
    const triple = createBuffer(thirdTransport)
    triple.reading(true)
    triple.writeBorrowedRange(Uint8Array.of(1, 2), 0, 2)
    triple.writeBorrowedRange(Uint8Array.of(3, 4), 0, 2)
    triple.writeBorrowedRange(Uint8Array.of(5, 6), 0, 2)
    triple.flush()
    triple.reading(false)

    expect<number[]>(thirdTransport.written()).toEqual([1, 2, 3, 4, 5, 6])
    expect<number>(triple.pendingBytes).toBe(0)
  })

  test('offers a slow socket about as much as it last took', (): void => {
    const offered: number[] = []

    /**
     * Notes how much it was offered
     * @class
     */
    class OfferTransport extends FakeTransport {
      /**
       * Takes what fits and notes the rest
       * @param bytes what was offered
       */
      public override write(bytes: Uint8Array): number {
        offered.push(bytes.length)
        return super.write(bytes)
      }
    }

    const transport = new OfferTransport(0)
    const buffer = createBuffer(transport)
    const expected: number[] = []
    for (let index = 0; index < 1024; index++) {
      const frame = new Uint8Array(1024).fill(index % 251)
      buffer.writeShared(frame)
      expected.push(...frame)
    }

    buffer.flush()
    buffer.send()
    while (buffer.pendingBytes > 0) {
      transport.budget = 16 * 1024
      buffer.drain()
    }

    const total = offered.reduce(
      (sum: number, size: number): number => sum + size,
      0,
    )
    expect<number[]>(transport.written()).toEqual(expected)
    expect<number>(total).toBeLessThan(expected.length * 4)
  })

  test('never changes bytes a socket is still holding', (): void => {
    const held: Uint8Array[] = []

    /**
     * Keeps the arrays it's given, like a Node socket
     * @class
     */
    class HoldingTransport extends FakeTransport {
      /**
       * Whether writes finish later
       */
      public readonly asyncWrite: boolean = true

      /**
       * Holds on to the bytes
       * @param bytes what was offered
       */
      public writeOwned(bytes: Uint8Array): number {
        held.push(bytes)
        return bytes.length
      }

      /**
       * Holds on to a copy
       * @param bytes what was offered
       */
      public override write(bytes: Uint8Array): number {
        return this.writeOwned(bytes.slice())
      }
    }

    const buffer = StreamOutbound.of(
      new HoldingTransport(),
      {
        highWaterMark: 1e6,
        lowWaterMark: 1,
        maxPendingBytes: 1e6,
        flushDelay: 0,
      },
      { writability: (): void => undefined, failed: (): void => undefined },
    )
    const expected: number[] = []
    for (const size of [8, 3000, 20_000, 40_000]) {
      const first = new Uint8Array(size).fill(1)
      const second = new Uint8Array(size).fill(2)
      expected.push(...first, ...second, 3, 4)

      buffer.reading(true)
      buffer.writeBorrowedRange?.(first, 0, size)
      buffer.writeBorrowedRange?.(second, 0, size)
      buffer.flush()
      buffer.reading(false)
      first.fill(9)
      second.fill(9)

      const offset = buffer.reserve(4)
      buffer.stagingBuffer.set([3, 4], offset)
      buffer.commit(2)
      buffer.flush()
      buffer.send()
    }

    expect<number>(buffer.pendingBytes).toBe(0)
    expect<number[]>([...Buffer.concat(held)]).toEqual(expected)
  })
})
