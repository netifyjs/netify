import { describe, expect, test } from 'bun:test'

import { BitReader, BitWriter, ByteBuf } from '../../../src/buffer/index.ts'

describe('BitWriter', (): void => {
  test('packs fields of mixed widths and reads them back', (): void => {
    const buffer = ByteBuf.allocate()
    const fields: [number, number][] = [
      [1, 1],
      [5, 3],
      [1023, 10],
      [0, 2],
      [0xdeadbeef, 32],
      [42, 7],
    ]

    const writer = new BitWriter(buffer)
    for (const [value, bits] of fields) writer.write(value, bits)
    writer.writeBoolean(true).finish()
    const reader = new BitReader(buffer)

    expect<number>(buffer.readableBytes).toBe(7)
    expect<number[]>(
      fields.map(([, bits]: [number, number]): number => reader.read(bits)),
    ).toEqual(fields.map(([value]: [number, number]): number => value))
    expect<boolean>(reader.readBoolean()).toBe(true)
  })
})
