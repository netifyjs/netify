import { describe, expect, test } from 'bun:test'

import { Quantizer } from '../../../src/buffer/index.ts'

describe('Quantizer', (): void => {
  test('stays within half a step and keeps to its range', (): void => {
    const position = new Quantizer({ min: -2048, max: 2048, bits: 20 })
    const samples = [-2048, -1000.123, 0, 0.004, 777.777, 2048]

    const worst = Math.max(
      ...samples.map((value: number): number =>
        Math.abs(position.decode(position.encode(value)) - value),
      ),
    )

    expect<number>(worst).toBeLessThanOrEqual(position.precision / 2)
    expect<number>(position.encode(-9999)).toBe(0)
    expect<number>(position.encode(9999)).toBe(2 ** 20 - 1)

    const max = 1473.513403362553
    const uneven = new Quantizer({ min: -441.0414037904176, max, bits: 32 })

    expect<number>(uneven.decode(2 ** 32 - 1)).toBe(max)
    expect<() => number>((): number => uneven.encode(Number.NaN)).toThrow(
      'Value is not a number',
    )
    expect<() => Quantizer>(
      (): Quantizer => new Quantizer({ min: -1e308, max: 1e308, bits: 8 }),
    ).toThrow('Range is not finite')
  })
})
