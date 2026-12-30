import { describe, expect, test } from 'bun:test'

import { ByteBuf, ByteBufPool, type Endian } from '../../src/buffer/index.ts'

describe('ByteBuf', (): void => {
  test('round trips numbers in both byte orders', (): void => {
    const endians: Endian[] = ['big', 'little']

    for (const endian of endians) {
      const buffer = ByteBuf.allocate(1)

      buffer
        .writeInt8(-5)
        .writeUint8(250)
        .writeInt16(-1234, endian)
        .writeUint16(65000, endian)
        .writeUint24(0xabcdef, endian)
        .writeInt32(-123456789, endian)
        .writeUint32(4000000000, endian)
        .writeInt64(-9007199254740993n, endian)
        .writeUint64(18446744073709551615n, endian)
        .writeFloat32(1.5, endian)
        .writeFloat64(Math.PI, endian)

      expect<number>(buffer.readInt8()).toBe(-5)
      expect<number>(buffer.readUint8()).toBe(250)
      expect<number>(buffer.readInt16(endian)).toBe(-1234)
      expect<number>(buffer.readUint16(endian)).toBe(65000)
      expect<number>(buffer.readUint24(endian)).toBe(0xabcdef)
      expect<number>(buffer.readInt32(endian)).toBe(-123456789)
      expect<number>(buffer.readUint32(endian)).toBe(4000000000)
      expect<bigint>(buffer.readInt64(endian)).toBe(-9007199254740993n)
      expect<bigint>(buffer.readUint64(endian)).toBe(18446744073709551615n)
      expect<number>(buffer.readFloat32(endian)).toBe(1.5)
      expect<number>(buffer.readFloat64(endian)).toBe(Math.PI)
      expect<number>(buffer.readableBytes).toBe(0)
    }

    const big = ByteBuf.allocate().writeUint32(0x01020304)
    const little = ByteBuf.allocate().writeUint32(0x01020304, 'little')
    expect<number[]>([...big.toUint8Array()]).toEqual([1, 2, 3, 4])
    expect<number[]>([...little.toUint8Array()]).toEqual([4, 3, 2, 1])
  })

  test('round trips varints and strings', (): void => {
    const buffer = ByteBuf.allocate(4)
    const unsigned = [0, 127, 128, 16384, 2 ** 31, Number.MAX_SAFE_INTEGER]
    const signed = [0, -1, 1, -64, 64, -(2 ** 52), 2 ** 52 - 1]

    for (const value of unsigned) buffer.writeVarUint(value)
    for (const value of signed) buffer.writeVarInt(value)
    const size = buffer.writeString('héllo ✓')

    expect<number[]>(unsigned.map((): number => buffer.readVarUint())).toEqual(
      unsigned,
    )
    expect<number[]>(signed.map((): number => buffer.readVarInt())).toEqual(
      signed,
    )
    expect<number>(size).toBe(10)
    expect<string>(buffer.readString(size)).toBe('héllo ✓')
    expect<string>(ByteBuf.fromString('\uFEFFhi').toString()).toBe('\uFEFFhi')
    expect<() => number>((): number =>
      ByteBuf.wrap(new Uint8Array(9).fill(0xff)).readVarUint(),
    ).toThrow('Varint is too long')
    expect<() => number>((): number =>
      ByteBuf.wrap(
        Uint8Array.of(...Array<number>(7).fill(255), 127),
      ).readVarUint(),
    ).toThrow('Varint is too large')
  })

  test('grows up to its maximum', (): void => {
    const buffer = ByteBuf.allocate(2, 8)

    buffer.writeUint32(7).writeUint32(9)

    expect<number>(buffer.capacity).toBe(8)
    expect<number>(buffer.readUint32()).toBe(7)
    expect<() => void>((): void => {
      buffer.writeUint8(3)
    }).toThrow('Capacity is exceeded')
    expect<() => void>((): void => {
      buffer.readUint64()
    }).toThrow('Index is out of range')
  })

  test('shares memory in slices and keeps to their bounds', (): void => {
    const buffer = ByteBuf.wrap(Uint8Array.of(1, 2, 3, 4, 5, 6))

    const copy = buffer.readBytes(2)
    const slice = buffer.readSlice(3)
    buffer.setUint8(4, 9)

    expect<number[]>([...copy]).toEqual([1, 2])
    expect<number[]>([...slice.toUint8Array()]).toEqual([3, 4, 9])
    expect<number>(slice.indexOf(9)).toBe(2)
    expect<number>(buffer.slice(0, 2).indexOf(9)).toBe(-1)
    expect<number>(buffer.slice(0, 2).indexOf(Uint8Array.of(2, 3))).toBe(-1)
    expect<() => ByteBuf>((): ByteBuf => slice.clear().writeUint32(0)).toThrow(
      'Capacity is exceeded',
    )

    const reads: ((view: ByteBuf) => unknown)[] = [
      (view: ByteBuf): number => view.readInt8(),
      (view: ByteBuf): number => view.readUint8(),
      (view: ByteBuf): number => view.readInt16(),
      (view: ByteBuf): number => view.readUint16('little'),
      (view: ByteBuf): number => view.readUint24(),
      (view: ByteBuf): number => view.readInt32(),
      (view: ByteBuf): number => view.readUint32('little'),
      (view: ByteBuf): bigint => view.readInt64(),
      (view: ByteBuf): bigint => view.readUint64(),
      (view: ByteBuf): number => view.readFloat32(),
      (view: ByteBuf): number => view.readFloat64(),
    ]
    const writes: ((view: ByteBuf) => ByteBuf)[] = [
      (view: ByteBuf): ByteBuf => view.writeInt8(1),
      (view: ByteBuf): ByteBuf => view.writeUint8(1),
      (view: ByteBuf): ByteBuf => view.writeInt16(1),
      (view: ByteBuf): ByteBuf => view.writeUint16(1, 'little'),
      (view: ByteBuf): ByteBuf => view.writeUint24(1),
      (view: ByteBuf): ByteBuf => view.writeInt32(1),
      (view: ByteBuf): ByteBuf => view.writeUint32(1, 'little'),
      (view: ByteBuf): ByteBuf => view.writeInt64(1n),
      (view: ByteBuf): ByteBuf => view.writeUint64(1n),
      (view: ByteBuf): ByteBuf => view.writeFloat32(1),
      (view: ByteBuf): ByteBuf => view.writeFloat64(1),
    ]
    const sizes = [1, 1, 2, 2, 3, 4, 4, 8, 8, 4, 8]
    const parent = ByteBuf.wrap(new Uint8Array(24).fill(7))

    sizes.forEach((size: number, at: number): void => {
      const short = parent.slice(8, size)
      short.writerIndex = size - 1
      const full = parent.slice(8, size)
      full.writerIndex = 1

      expect<() => unknown>((): unknown => reads[at]?.(short)).toThrow(
        'Index is out of range',
      )
      expect<() => unknown>((): unknown => writes[at]?.(full)).toThrow(
        'Capacity is exceeded',
      )
      expect<number[]>([short.readerIndex, full.writerIndex]).toEqual([0, 1])
      expect<unknown>(reads[at]?.(parent.slice(8, size))).toBeDefined()
    })

    expect<number[]>([...parent.array]).toEqual(Array<number>(24).fill(7))
  })

  test('copies bytes that came in a Buffer', (): void => {
    const source = Buffer.alloc(4096, 1)
    const buffer = ByteBuf.wrap(source)
    const copy = buffer.copy()
    const read = buffer.readBytes(1024)
    source.fill(2)

    expect<number>(copy.getUint8(0)).toBe(1)
    expect<number | undefined>(read[0]).toBe(1)
  })

  test('goes back to its pool on the last release', (): void => {
    const pool = new ByteBufPool()
    const source = ByteBuf.wrap(Uint8Array.of(1, 2, 3))
    const frame = source.sliceInto(1, 2, ByteBuf.forPool(pool))
    const detached = source.sliceInto(0, 1, ByteBuf.forPool(pool))

    frame.retain()
    const first = frame.release()
    const last = frame.release()
    detached.detach().release()

    expect<boolean[]>([first, last]).toEqual([false, true])
    expect<number>(frame.array.length).toBe(0)
    expect<number>(frame.capacity).toBe(0)
    expect<ByteBuf | null>(pool.take()).toBe(frame)
    expect<ByteBuf | null>(pool.take()).toBeNull()
  })

  test('reuses pooled buffers from a flat stack and enforces limit and discard', (): void => {
    const pool = new ByteBufPool(3)
    const first = ByteBuf.forPool(pool)
    const second = ByteBuf.forPool(pool)
    const third = ByteBuf.forPool(pool)
    const extra = ByteBuf.forPool(pool)

    pool.give(first)
    pool.give(second)
    pool.give(third)
    pool.give(extra)

    expect<ByteBuf | null>(pool.take(64)).toBe(third)
    expect<ByteBuf | null>(pool.take(1024)).toBe(second)
    expect<ByteBuf | null>(pool.take()).toBe(first)
    expect<ByteBuf | null>(pool.take()).toBeNull()
    expect<ByteBuf | null>(pool.take(-1)).toBeNull()

    const discard = new ByteBufPool(0)
    discard.give(first)
    expect<boolean>(discard.isDiscard).toBe(true)
    expect<ByteBuf | null>(discard.take()).toBeNull()
    expect<ByteBuf | null>(discard.take(64)).toBeNull()
  })
})
