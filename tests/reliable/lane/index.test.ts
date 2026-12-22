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

  test('prunes stale unordered groups on held byte pressure and 16-bit wrap', (): void => {
    const delivered: Uint8Array[] = []
    const deliver = (content: Uint8Array): void => {
      delivered.push(content)
    }

    const starved = new Lane(
      { delivery: 'reliable-unordered' },
      { window: 8, maxMessageSize: 512, maxHeldBytes: 450 },
    )
    expect<boolean>(
      starved.receive(0, 0, 2, new Uint8Array(100).fill(1), deliver),
    ).toBe(true)
    for (let id = 1; id < 8; id++) {
      expect<boolean>(
        starved.receive(id, 0, 1, new Uint8Array([id]), deliver),
      ).toBe(true)
    }

    expect<boolean>(
      starved.receive(8, 0, 2, new Uint8Array(100).fill(2), deliver),
    ).toBe(true)
    expect<boolean>(
      starved.receive(9, 1, 2, new Uint8Array(100).fill(3), deliver),
    ).toBe(true)
    expect<number>(delivered.at(-1)?.length ?? 0).toBe(200)

    const wrapped = new Lane(
      { delivery: 'reliable-unordered' },
      { window: 8, maxMessageSize: 512, maxHeldBytes: 4096 },
    )
    expect<boolean>(
      wrapped.receive(0, 0, 3, new Uint8Array([1, 2]), deliver),
    ).toBe(true)
    for (let id = 1; id < 0x10000; id++) {
      expect<boolean>(
        wrapped.receive(id & 0xffff, 0, 1, new Uint8Array([9]), deliver),
      ).toBe(true)
    }

    expect<boolean>(
      wrapped.receive(0, 0, 2, new Uint8Array([10, 20]), deliver),
    ).toBe(true)
    expect<boolean>(
      wrapped.receive(1, 1, 2, new Uint8Array([30, 40]), deliver),
    ).toBe(true)
    expect<number[]>([...(delivered.at(-1) ?? [])]).toEqual([10, 20, 30, 40])

    const accounting = new Lane(
      { delivery: 'reliable-unordered' },
      { window: 8, maxMessageSize: 1024, maxHeldBytes: 1200 },
    )
    for (let index = 0; index < 6; index++) {
      expect<boolean>(
        accounting.receive(
          index,
          index,
          7,
          new Uint8Array(40).fill(1),
          deliver,
        ),
      ).toBe(true)
    }

    expect<boolean>(
      accounting.receive(7, 0, 1, new Uint8Array([7]), deliver),
    ).toBe(true)
    expect<boolean>(
      accounting.receive(8, 0, 1, new Uint8Array([8]), deliver),
    ).toBe(true)
    expect<boolean>(
      accounting.receive(9, 0, 1, new Uint8Array([9]), deliver),
    ).toBe(true)
    expect<boolean>(
      accounting.receive(6, 6, 7, new Uint8Array(40).fill(2), deliver),
    ).toBe(true)
    expect<boolean>(
      accounting.receive(10, 0, 2, new Uint8Array(1300).fill(3), deliver),
    ).toBe(false)
  })

  test('gives each reassembled lane message its own backing buffer and copying slice', (): void => {
    const check = (
      delivery: 'reliable-ordered' | 'reliable-unordered',
    ): void => {
      const delivered: Uint8Array[] = []
      const lane = new Lane(
        { delivery },
        { window: 8, maxMessageSize: 512, maxHeldBytes: 4096 },
      )
      const deliver = (bytes: Uint8Array): void => {
        delivered.push(bytes)
      }

      lane.receive(0, 0, 2, new Uint8Array([1, 2]), deliver)
      lane.receive(1, 1, 2, new Uint8Array([3, 4]), deliver)
      lane.receive(2, 0, 2, new Uint8Array([5, 6]), deliver)
      lane.receive(3, 1, 2, new Uint8Array([7, 8]), deliver)

      const first = delivered[0]
      const second = delivered[1]
      if (first === undefined || second === undefined) {
        throw new Error('Missing reassembled messages')
      }

      expect<boolean>(first.buffer === second.buffer).toBe(false)
      expect<number>(first.byteOffset).toBe(0)
      expect<number>(first.buffer.byteLength).toBe(first.byteLength)
      expect<number>(second.byteOffset).toBe(0)
      expect<number>(second.buffer.byteLength).toBe(second.byteLength)

      const copy = first.slice()
      copy[0] = 99
      expect<number | undefined>(first[0]).toBe(1)
    }

    check('reliable-ordered')
    check('reliable-unordered')
  })
})
