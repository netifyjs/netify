import { describe, expect, test } from 'bun:test'

import { SharedRingBuffer } from '../../../src/worker/ring/index.ts'

const workerScript = new URL('../../fixtures/ring/index.ts', import.meta.url)
  .href

/**
 * Report returned by the ring consumer fixture
 */
type RingReport = {
  /**
   * Frames read and verified
   */
  readonly received: number

  /**
   * Whether every frame matched its expected bytes
   */
  readonly valid: boolean
}

describe('SharedRingBuffer', (): void => {
  test('wraps cleanly with sentinels, respects boundaries and supports non-destructive readInto', (): void => {
    const ring = SharedRingBuffer.create({ capacity: 64 })
    const peer = SharedRingBuffer.from(ring.buffer)

    expect<number>(ring.capacity).toBe(64)
    expect<number>(ring.readableBytes).toBe(0)
    expect<number>(ring.writableBytes).toBe(60)
    expect<Uint8Array | null>(peer.read()).toBeNull()
    expect<number>(peer.readInto(new Uint8Array(8))).toBe(-1)

    expect<boolean>(ring.write(new Uint8Array(57))).toBe(false)
    expect<boolean>(ring.write(new Uint8Array(56))).toBe(true)
    expect<number>(ring.readableBytes).toBe(60)
    expect<number>(ring.writableBytes).toBe(0)
    expect<boolean>(ring.write(new Uint8Array(0))).toBe(false)

    const maxFrame = peer.read()
    expect<number>(maxFrame?.length ?? -1).toBe(56)
    expect<number>(ring.readableBytes).toBe(0)

    const first = Uint8Array.of(1, 2, 3)
    const second = Uint8Array.of(10, 11, 12, 13, 14, 15, 16, 17, 18)
    expect<boolean>(ring.write(first)).toBe(true)
    expect<number | undefined>(new Uint32Array(ring.buffer, 192, 16)[15]).toBe(
      0xffffffff,
    )
    expect<boolean>(ring.write(new Uint8Array(0))).toBe(true)
    expect<boolean>(ring.write(second)).toBe(true)

    const tooSmall = new Uint8Array(2)
    expect<number>(peer.readInto(tooSmall)).toBe(-2)
    const exactFirst = new Uint8Array(3)
    expect<number>(peer.readInto(exactFirst)).toBe(3)
    expect<Uint8Array>(exactFirst).toEqual(first)

    expect<Uint8Array | null>(peer.read()).toEqual(new Uint8Array(0))

    const tooSmallSecond = new Uint8Array(4)
    expect<number>(peer.readInto(tooSmallSecond)).toBe(-2)
    const target = new Uint8Array(16)
    const length = peer.readInto(target)
    expect<number>(length).toBe(second.length)
    expect<Uint8Array>(target.subarray(0, length)).toEqual(second)
    expect<number>(peer.readInto(target)).toBe(-1)
  })

  test('rejects invalid options and malformed shared buffers', (): void => {
    for (const capacity of [0, 32, 63, 128.5, Number.NaN, 0x40000001]) {
      expect<() => SharedRingBuffer>((): SharedRingBuffer =>
        SharedRingBuffer.create({ capacity }),
      ).toThrow('Ring capacity is invalid')
    }

    expect<number>(SharedRingBuffer.create({ capacity: 65 }).capacity).toBe(128)
    expect<() => SharedRingBuffer>((): SharedRingBuffer =>
      SharedRingBuffer.from(
        new ArrayBuffer(256) as unknown as SharedArrayBuffer,
      ),
    ).toThrow('Buffer is not a SharedArrayBuffer')
    expect<() => SharedRingBuffer>((): SharedRingBuffer =>
      SharedRingBuffer.from(new SharedArrayBuffer(128)),
    ).toThrow('Ring buffer is too small')

    const badMagic = new SharedArrayBuffer(192 + 64)
    expect<() => SharedRingBuffer>((): SharedRingBuffer =>
      SharedRingBuffer.from(badMagic),
    ).toThrow('Ring header is invalid')

    const badCapacity = SharedRingBuffer.create({ capacity: 64 }).buffer
    Atomics.store(new Int32Array(badCapacity), 1, 96)
    expect<() => SharedRingBuffer>((): SharedRingBuffer =>
      SharedRingBuffer.from(badCapacity),
    ).toThrow('Ring capacity is invalid')

    const badPosition = SharedRingBuffer.create({ capacity: 64 }).buffer
    Atomics.store(new Int32Array(badPosition), 16, 3)
    expect<() => SharedRingBuffer>((): SharedRingBuffer =>
      SharedRingBuffer.from(badPosition),
    ).toThrow('Ring positions are invalid')
  })

  test('transfers thousands of frames across worker threads via shared memory', async (): Promise<void> => {
    const count = 4000
    const ring = SharedRingBuffer.create({ capacity: 1024 })
    const worker = new Worker(workerScript)
    const done = Promise.withResolvers<RingReport>()

    worker.onmessage = (event: MessageEvent<RingReport>): void => {
      done.resolve(event.data)
    }
    worker.onerror = (event: ErrorEvent): void => {
      done.reject(new Error(event.message))
    }

    worker.postMessage({
      /**
       * Backing shared memory for the consumer
       */
      buffer: ring.buffer,
      /**
       * Total frames the producer will write
       */
      count,
    })

    for (let sequence = 0; sequence < count; sequence++) {
      const length = sequence % 10 === 0 ? 0 : 4 + ((sequence * 7) % 120)
      const frame = new Uint8Array(length)
      if (length >= 4) {
        frame[0] = (sequence >>> 24) & 0xff
        frame[1] = (sequence >>> 16) & 0xff
        frame[2] = (sequence >>> 8) & 0xff
        frame[3] = sequence & 0xff
        const tag = sequence & 0xff
        for (let index = 4; index < length; index++) {
          frame[index] = (tag + index) & 0xff
        }
      }

      while (!ring.write(frame)) {
        ring.notify(1)
        await Bun.sleep(0)
      }

      if ((sequence & 15) === 0 || sequence === count - 1) ring.notify(1)
    }

    const report = await done.promise
    worker.terminate()

    expect<RingReport>(report).toEqual({ received: count, valid: true })
    expect<number>(ring.readableBytes).toBe(0)
  }, 15000)

  test('rejects corrupted peer offsets and inflated record lengths', (): void => {
    const ring = SharedRingBuffer.create({ capacity: 64 })
    const peer = SharedRingBuffer.from(ring.buffer)
    const header = new Int32Array(ring.buffer, 0, 48)
    const words = new Uint32Array(ring.buffer, 192, 16)

    Atomics.store(header, 16, 3)
    expect<() => Uint8Array | null>((): Uint8Array | null =>
      peer.read(),
    ).toThrow('Ring header is corrupted')
    expect<() => number>((): number =>
      peer.readInto(new Uint8Array(16)),
    ).toThrow('Ring header is corrupted')

    Atomics.store(header, 16, 64)
    expect<() => Uint8Array | null>((): Uint8Array | null =>
      peer.read(),
    ).toThrow('Ring header is corrupted')

    Atomics.store(header, 16, 0)
    Atomics.store(header, 32, -4)
    expect<() => boolean>((): boolean =>
      ring.write(Uint8Array.of(1, 2)),
    ).toThrow('Ring header is corrupted')

    Atomics.store(header, 32, 0)
    expect<boolean>(ring.write(Uint8Array.of(1, 2, 3, 4))).toBe(true)
    words[0] = 20
    expect<() => Uint8Array | null>((): Uint8Array | null =>
      peer.read(),
    ).toThrow('Frame is corrupted')
    expect<() => number>((): number =>
      peer.readInto(new Uint8Array(64)),
    ).toThrow('Frame is corrupted')

    words[0] = 0xffffffff
    expect<() => Uint8Array | null>((): Uint8Array | null =>
      peer.read(),
    ).toThrow('Frame is corrupted')
  })

  test('writes frames larger than half capacity on an empty ring from any offset', (): void => {
    const ring = SharedRingBuffer.create({ capacity: 64 })
    const peer = SharedRingBuffer.from(ring.buffer)

    const half = Uint8Array.from(
      { length: 28 },
      (_: unknown, index: number): number => index + 1,
    )
    expect<boolean>(ring.write(half)).toBe(true)
    expect<Uint8Array | null>(peer.read()).toEqual(half)
    expect<number>(ring.readableBytes).toBe(0)
    expect<number>(ring.writableBytes).toBe(60)

    const large = Uint8Array.from(
      { length: 44 },
      (_: unknown, index: number): number => (index * 3 + 7) & 0xff,
    )
    expect<boolean>(ring.write(large)).toBe(true)
    expect<Uint8Array | null>(peer.read()).toEqual(large)
    expect<number>(ring.readableBytes).toBe(0)

    const maximum = Uint8Array.from(
      { length: 56 },
      (_: unknown, index: number): number => (255 - index) & 0xff,
    )
    expect<boolean>(ring.write(maximum)).toBe(true)
    const target = new Uint8Array(56)
    expect<number>(peer.readInto(target)).toBe(56)
    expect<Uint8Array>(target).toEqual(maximum)
    expect<number>(ring.readableBytes).toBe(0)
  })
})
