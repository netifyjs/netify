import { describe, expect, test } from 'bun:test'

import type { ByteBuf } from '../../../src/buffer/index.ts'
import { ThreadInbox } from '../../../src/threads/inbox/index.ts'
import { ThreadOutbox } from '../../../src/threads/outbox/index.ts'
import { ThreadRing } from '../../../src/threads/ring/index.ts'

/**
 * Both ends of a small ring, wired up on one thread
 * @class
 */
class Pipe {
  /**
   * Writing end
   */
  public readonly outbox: ThreadOutbox

  /**
   * Text of each record that arrived
   */
  public readonly received: string[]

  /**
   * Errors handling a record
   */
  public readonly failures: unknown[]

  /**
   * How often the writer was told about room
   */
  public rooms: number

  /**
   * Reading end
   */
  private readonly inbox: ThreadInbox

  /**
   * Records whose bytes are still borrowed
   */
  private readonly borrowed: Uint8Array[]

  /**
   * @param capacity bytes the ring holds
   * @param isBorrowing whether records are read at the end of a turn
   */
  public constructor(capacity: number, isBorrowing = false) {
    const memory = ThreadRing.memory(capacity)

    this.received = []
    this.failures = []
    this.borrowed = []
    this.rooms = 0
    this.outbox = new ThreadOutbox(
      new ThreadRing(memory),
      (): void => undefined,
      (): void => undefined,
      (): void => {
        this.rooms += 1
      },
    )
    this.inbox = new ThreadInbox(
      new ThreadRing(memory),
      (kind: number, _: number, size: number, batch: ByteBuf): void => {
        if (isBorrowing) {
          const start = batch.arrayOffset + batch.readerIndex
          this.borrowed.push(batch.array.subarray(start, start + size))
          return
        }

        const text = batch.readString(size)
        if (kind === 0) throw new Error(text)
        this.received.push(text)
      },
      (error: unknown): void => {
        this.failures.push(error)
      },
      (): void => {
        this.outbox.push()
      },
      isBorrowing
        ? (): void => {
            for (const bytes of this.borrowed.splice(0)) {
              this.received.push(Buffer.from(bytes).toString())
            }
          }
        : null,
    )
  }

  /**
   * Moves everything across
   */
  public settle(): void {
    this.outbox.push()
    while (this.inbox.drain()) this.outbox.push()
  }
}

describe('ThreadRing', (): void => {
  test('carries records of every size around the end of the ring', (): void => {
    const pipe = new Pipe(256)
    const sent = Array.from({ length: 400 }, (_: unknown, index: number) =>
      String(index).padEnd((index * 37) % 1500, 'x'),
    )

    for (const text of sent) {
      pipe.outbox.text(1, 7, text)
      if (text.length % 3 === 0) pipe.settle()
    }

    pipe.settle()
    expect<string[]>(pipe.received).toEqual(sent)
    expect<number>(pipe.outbox.backlog).toBe(0)
  })

  test('keeps borrowed bytes intact for a whole turn', (): void => {
    const pipe = new Pipe(256 * 1024, true)
    const sent = Array.from({ length: 300 }, (_: unknown, index: number) =>
      String(index).padEnd(
        index % 50 === 7 ? 700_000 : (index * 7919) % 30_000,
        String(index % 10),
      ),
    )

    for (const text of sent) pipe.outbox.text(1, 7, text)
    pipe.settle()

    expect<boolean>(
      pipe.received.length === sent.length &&
        sent.every(
          (text: string, index: number): boolean =>
            pipe.received[index] === text,
        ),
    ).toBe(true)
  })

  test('says when it fills up and when there is room again', (): void => {
    const pipe = new Pipe(1024)
    const piece = 'x'.repeat(64 * 1024)
    while (!pipe.outbox.isFull) pipe.outbox.text(1, 1, piece)

    const before = pipe.outbox.backlog
    pipe.settle()

    expect<number>(before).toBeGreaterThanOrEqual(ThreadOutbox.limit)
    expect<boolean>(pipe.outbox.isFull).toBe(false)
    expect<number>(pipe.rooms).toBe(1)
    expect<boolean>(
      pipe.received.every((text: string): boolean => text === piece),
    ).toBe(true)
  })

  test('carries on after a record that fails', (): void => {
    const pipe = new Pipe(256)
    pipe.outbox.text(1, 1, 'one')
    pipe.outbox.text(0, 1, 'broken')
    pipe.outbox.text(1, 1, 'two')
    pipe.settle()

    expect<string[]>(pipe.received).toEqual(['one', 'two'])
    expect<unknown[]>(pipe.failures).toEqual([new Error('broken')])
  })

  test('forgets a record that was never finished', (): void => {
    const pipe = new Pipe(256)
    pipe.outbox.text(1, 1, 'one')
    pipe.outbox.begin(1, 1).writeUint16(7)
    pipe.outbox.text(1, 1, 'two')
    pipe.outbox.begin(1, 1).writeUint16(7)
    pipe.settle()

    expect<string[]>(pipe.received).toEqual(['one', 'two'])
    expect<number>(pipe.outbox.backlog).toBe(0)
  })
})
