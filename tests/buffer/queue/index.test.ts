import { describe, expect, test } from 'bun:test'

import { RingQueue } from '../../../src/buffer/queue/index.ts'

describe('RingQueue', (): void => {
  test('preserves order across wrap-around and growth', (): void => {
    const queue = new RingQueue<number>({ initialCapacity: 3 })

    expect<boolean>(queue.isEmpty).toBe(true)
    expect<number | undefined>(queue.peek()).toBeUndefined()
    expect<number | undefined>(queue.shift()).toBeUndefined()

    queue.push(1)
    queue.push(2)
    queue.push(3)
    expect<number | undefined>(queue.shift()).toBe(1)
    expect<number | undefined>(queue.shift()).toBe(2)

    for (let value = 4; value <= 20; value++) queue.push(value)

    expect<number>(queue.length).toBe(18)
    expect<boolean>(queue.isEmpty).toBe(false)
    expect<number | undefined>(queue.peek()).toBe(3)
    expect<number | undefined>(queue.at(0)).toBe(3)
    expect<number | undefined>(queue.at(5)).toBe(8)
    expect<number | undefined>(queue.at(-1)).toBe(20)
    expect<number | undefined>(queue.at(18)).toBeUndefined()
    expect<number | undefined>(queue.at(-19)).toBeUndefined()
    expect<number | undefined>(queue.at(1.5)).toBeUndefined()

    const drained: number[] = []
    while (!queue.isEmpty) {
      const value = queue.shift()
      if (value !== undefined) drained.push(value)
    }

    expect<number[]>(drained).toEqual(
      Array.from(
        { length: 18 },
        (_: unknown, index: number): number => index + 3,
      ),
    )
    expect<number>(queue.length).toBe(0)
    expect<number | undefined>(queue.shift()).toBeUndefined()
  })

  test('puts items back at the front across wrap-around and growth', (): void => {
    const queue = new RingQueue<number>({ initialCapacity: 2 })
    queue.push(3)
    queue.unshift(2)
    queue.unshift(1)
    queue.push(4)

    const drained: (number | undefined)[] = []
    while (!queue.isEmpty) drained.push(queue.shift())

    expect<(number | undefined)[]>(drained).toEqual([1, 2, 3, 4])
  })

  test('clears popped and cleared slots and rejects invalid capacities', (): void => {
    const queue = new RingQueue<{ readonly id: number }>({ initialCapacity: 4 })
    queue.push({ id: 1 })
    queue.push({ id: 2 })
    queue.push({ id: 3 })

    expect<number | undefined>(queue.shift()?.id).toBe(1)
    const slots = (
      queue as unknown as {
        readonly items: ({ readonly id: number } | undefined)[]
      }
    ).items
    expect<{ readonly id: number } | undefined>(slots[0]).toBeUndefined()

    queue.clear()
    expect<boolean>(queue.isEmpty).toBe(true)
    expect<number>(queue.length).toBe(0)
    expect<boolean>(
      slots.every(
        (slot: { readonly id: number } | undefined): boolean =>
          slot === undefined,
      ),
    ).toBe(true)

    for (const invalid of [0, -4, 1.5, Number.NaN, 0x40000001]) {
      expect<() => RingQueue<number>>(
        (): RingQueue<number> =>
          new RingQueue<number>({ initialCapacity: invalid }),
      ).toThrow('Initial capacity is invalid')
    }
  })
})
