import { describe, expect, test } from 'bun:test'

import { Lane, type Outgoing } from '../../../src/reliable/index.ts'

describe('Lane', (): void => {
  test('caps what an unordered lane holds for unfinished messages', (): void => {
    const lane = new Lane(
      { delivery: 'reliable-unordered' },
      { window: 8, maxMessageSize: 250, maxHeldBytes: 1000 },
    )
    const piece = new Uint8Array(100).fill(1)
    const delivered: Uint8Array[] = []
    const deliver = (content: Uint8Array): void => {
      delivered.push(content)
    }

    const kept = [
      lane.receive(2, 1, 2, piece, deliver),
      lane.receive(2, 1, 2, piece, deliver),
      lane.receive(1, 0, 2, piece, deliver),
      lane.receive(1, 0, 2, piece, deliver),
    ]
    const refused = [
      lane.receive(8, 0, 2, piece, deliver),
      lane.receive(4, 0, 3, piece, deliver),
      lane.receive(5, 1, 3, piece, deliver),
      lane.receive(6, 2, 3, piece, deliver),
      lane.receive(6, 2, 4, piece, deliver),
    ]

    expect<boolean[]>(kept).toEqual([true, true, true, true])
    expect<boolean[]>(refused).toEqual([false, true, true, false, false])
    expect<number[]>(
      delivered.map((content: Uint8Array): number => content.length),
    ).toEqual([200])
  })

  test('keeps order, drops repeats and tracks its flight as ids spread past its first slots', (): void => {
    const limits = { window: 256, maxMessageSize: 250, maxHeldBytes: 100_000 }
    const ordered = new Lane({ delivery: 'reliable-ordered' }, limits)
    const unordered = new Lane({ delivery: 'reliable-unordered' }, limits)
    const sender = new Lane({ delivery: 'reliable-ordered' }, limits)
    const inOrder: number[] = []
    const once: number[] = []
    const ids = Array.from(
      { length: 100 },
      (_: unknown, id: number): number => id,
    )

    for (const id of ids.toReversed()) {
      const payload = Uint8Array.of(id)
      ordered.receive(id, 0, 1, payload, (content: Uint8Array): void => {
        inOrder.push(content[0] ?? -1)
      })
      for (let copy = 0; copy < 2; copy++) {
        unordered.receive(id, 0, 1, payload, (content: Uint8Array): void => {
          once.push(content[0] ?? -1)
        })
      }
    }

    sender.enqueue(
      0,
      ids.map((id: number): Uint8Array => Uint8Array.of(id)),
    )
    const flight: Outgoing[] = []
    for (let next = sender.peek(); next !== undefined; next = sender.peek()) {
      sender.launch(next)
      sender.dequeue()
      flight.push(next)
    }

    const waiting = sender.waiting
    const far = [sender.flying(0)?.id, sender.flying(99)?.id, sender.flights]
    for (const message of flight.toReversed()) sender.acknowledge(message)

    expect<number[]>(inOrder).toEqual(ids)
    expect<number[]>(once).toEqual(ids.toReversed())
    expect<(number | undefined)[]>(far).toEqual([0, 99, 100])
    expect<number>(waiting).toBe(0)
    expect<number>(sender.flights).toBe(0)
    expect<number>(sender.queuedBytes).toBe(0)
    expect<number>(sender.flightStart).toBe(sender.flightEnd)
  })

  test('caps ordered held bytes, assembled size and mismatched fragments', (): void => {
    const lane = new Lane(
      { delivery: 'reliable-ordered' },
      { window: 16, maxMessageSize: 150, maxHeldBytes: 200 },
    )
    const delivered: Uint8Array[] = []
    const deliver = (content: Uint8Array): void => {
      delivered.push(content)
    }
    const piece = new Uint8Array(100).fill(7)

    expect<boolean>(lane.receive(1, 0, 1, piece, deliver)).toBe(true)
    expect<boolean>(lane.receive(2, 0, 1, piece, deliver)).toBe(true)
    expect<boolean>(lane.receive(3, 0, 1, piece, deliver)).toBe(false)
    expect<boolean>(lane.receive(0, 0, 1, new Uint8Array(10), deliver)).toBe(
      true,
    )
    expect<number[]>(
      delivered.map((content: Uint8Array): number => content.length),
    ).toEqual([10, 100, 100])

    expect<boolean>(lane.receive(3, 0, 2, piece, deliver)).toBe(true)
    expect<boolean>(lane.receive(4, 1, 2, piece, deliver)).toBe(true)
    expect<number>(delivered.length).toBe(3)

    expect<boolean>(lane.receive(5, 1, 2, new Uint8Array(10), deliver)).toBe(
      true,
    )
    expect<boolean>(lane.receive(6, 0, 1, new Uint8Array(12), deliver)).toBe(
      true,
    )
    expect<number[]>(
      delivered.map((content: Uint8Array): number => content.length),
    ).toEqual([10, 100, 100, 12])

    const unordered = new Lane(
      { delivery: 'reliable-unordered' },
      { window: 4, maxMessageSize: 1024, maxHeldBytes: 2048 },
    )
    expect<boolean>(
      unordered.receive(0, 0, 4, new Uint8Array(0), deliver),
    ).toBe(false)
    for (let id = 0; id < 20; id++) {
      expect<boolean>(
        unordered.receive(id, 0, 2, new Uint8Array([id]), deliver),
      ).toBe(true)
    }

    expect<boolean>(
      unordered.receive(20, 0, 2, new Uint8Array([1]), deliver),
    ).toBe(true)
    expect<boolean>(
      unordered.receive(21, 1, 2, new Uint8Array([2]), deliver),
    ).toBe(true)
    expect<number>(delivered.at(-1)?.length ?? 0).toBe(2)
  })
})
