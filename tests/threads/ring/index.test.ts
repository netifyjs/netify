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
   * @param capacity bytes the ring holds
   */
  public constructor(capacity: number) {
    const memory = ThreadRing.memory(capacity)

    this.received = []
    this.failures = []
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
})
