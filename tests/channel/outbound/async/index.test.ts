import { describe, expect, test } from 'bun:test'

import { AsyncOutbound } from '../../../../src/channel/outbound/async/index.ts'
import { FakeTransport } from '../../../fixtures/transport/index.ts'

/**
 * Fake socket that keeps the arrays it's handed
 * @class
 */
class KeepingTransport extends FakeTransport {
  /**
   * Every array handed over, oldest first
   */
  public readonly kept: Uint8Array[] = []

  /**
   * Takes an array whole
   * @param bytes array to hold on to
   */
  public writeOwned(bytes: Uint8Array): number {
    this.kept.push(bytes)
    return bytes.length
  }
}

/**
 * Outbound side with roomy limits on a fake socket
 * @param transport where its bytes go
 */
const createOutbound = (transport: KeepingTransport): AsyncOutbound =>
  new AsyncOutbound(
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
 * Sends pieces to a new socket and hands back what it was given
 * @param pieces what to queue, in order
 */
const deliver = (pieces: readonly Uint8Array[]): Uint8Array[] => {
  const transport = new KeepingTransport()
  const outbound = createOutbound(transport)

  for (const piece of pieces) outbound.writeShared(piece)
  outbound.flush()
  outbound.send()
  return transport.kept
}

describe('AsyncOutbound', (): void => {
  test('hands sockets with the same shared pieces one joined array', (): void => {
    const pieces = [
      new Uint8Array([1, 2]),
      new Uint8Array([3]),
      new Uint8Array([4]),
    ]
    const [first, second, third] = pieces.map((): Uint8Array[] =>
      deliver(pieces),
    )

    expect<Uint8Array[] | undefined>(first).toEqual([
      new Uint8Array([1, 2, 3, 4]),
    ])
    expect<Uint8Array[] | undefined>(second).toEqual(first ?? [])
    expect<boolean>(third?.[0] === second?.[0]).toBe(true)
  })

  test('sends each socket its own pieces after a shared start', (): void => {
    const start = [new Uint8Array([1]), new Uint8Array([2])]
    const joined = (extra: readonly Uint8Array[]): number[] =>
      deliver([...start, ...extra]).flatMap((bytes: Uint8Array): number[] => [
        ...bytes,
      ])

    expect<number[]>(joined([])).toEqual([1, 2])
    expect<number[]>(joined([])).toEqual([1, 2])
    expect<number[]>(joined([new Uint8Array([3])])).toEqual([1, 2, 3])
    expect<number[]>(joined([new Uint8Array([4])])).toEqual([1, 2, 4])
    expect<number[]>(
      deliver([...start.slice(0, 1), new Uint8Array([5])]).flatMap(
        (bytes: Uint8Array): number[] => [...bytes],
      ),
    ).toEqual([1, 5])
  })

  test('sends the new bytes of a large array its owner reuses', (): void => {
    const transport = new KeepingTransport()
    const outbound = createOutbound(transport)
    const reused = [new Uint8Array(5000), new Uint8Array(5000)]

    for (const value of [1, 2, 3, 4]) {
      for (const bytes of reused) outbound.write(bytes.fill(value))
      outbound.flush()
      outbound.send()
    }

    expect<(number | undefined)[]>(
      transport.kept.map((bytes: Uint8Array): number | undefined => bytes[0]),
    ).toEqual([1, 2, 3, 4])
  })
})
