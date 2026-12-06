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
})
