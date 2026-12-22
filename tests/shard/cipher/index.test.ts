import { describe, expect, test } from 'bun:test'
import { deserialize } from 'bun:jsc'

import { LinkCipher } from '../../../src/shard/cipher/index.ts'
import { LinkHandshake } from '../../../src/shard/handshake/index.ts'
import { ShardLink } from '../../../src/shard/index.ts'
import { TestPorts } from '../../fixtures/ports/index.ts'

describe('LinkCipher', (): void => {
  test('opens frames once, in order and untouched', (): void => {
    const handshake = new LinkHandshake('forest')
    const dialled = LinkHandshake.nonce()
    const answered = LinkHandshake.nonce()
    const sender = handshake.cipher(5, dialled, answered)
    const receiver = handshake.cipher(5, dialled, answered)
    const late = handshake.cipher(5, dialled, answered)
    const stranger = new LinkHandshake('desert').cipher(5, dialled, answered)
    const text = new TextEncoder().encode('ana')

    const first = sender.seal(text)
    const second = sender.seal(text)
    const bent = Uint8Array.from(second)
    bent[0] = (bent[0] ?? 0) ^ 1

    expect<Uint8Array | null>(receiver.open(first)).toEqual(text)
    expect<Uint8Array | null>(receiver.open(bent)).toBeNull()
    expect<Uint8Array | null>(late.open(second)).toBeNull()
    expect<Uint8Array | null>(stranger.open(first)).toBeNull()

    expect<number>(LinkCipher.maxCounter).toBe(0xffff_ffff)
    const limitSender = handshake.cipher(5, dialled, answered)
    const limitReceiver = handshake.cipher(5, dialled, answered)
    ;(limitSender as unknown as { counter: number }).counter =
      LinkCipher.maxCounter - 1
    ;(limitReceiver as unknown as { counter: number }).counter =
      LinkCipher.maxCounter - 1
    const last = limitSender.seal(text)

    expect<Uint8Array | null>(limitReceiver.open(last)).toEqual(text)
    expect<() => Uint8Array>((): Uint8Array => limitSender.seal(text)).toThrow(
      'Frame counter is exhausted',
    )
    expect<() => Uint8Array | null>((): Uint8Array | null =>
      limitReceiver.open(last),
    ).toThrow('Frame counter is exhausted')
  })

  test('seals what a link sends over TCP', async (): Promise<void> => {
    const handshake = new LinkHandshake('forest')
    const frames: Uint8Array[] = []
    const answered = LinkHandshake.nonce()
    let pending = Buffer.alloc(0)
    const listener = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        /**
         * Answers the hello
         */
        data: (socket, bytes: Uint8Array): void => {
          pending = Buffer.concat([pending, bytes])

          while (pending.length >= 4) {
            const size = pending.readUInt32BE(0)
            if (pending.length < 4 + size) return
            frames.push(Uint8Array.from(pending.subarray(4, 4 + size)))
            pending = pending.subarray(4 + size)
            const hello = frames.length === 1 ? frames[0] : undefined
            const greeting =
              hello === undefined ? null : LinkHandshake.readHello(hello)
            if (greeting === null) continue

            const reply = handshake.challenge(greeting, answered)
            const head = Buffer.alloc(4)
            head.writeUInt32BE(reply.length)
            socket.write(Buffer.concat([head, reply]))
          }
        },
      },
    })
    const link = await ShardLink.open({
      id: 0,
      peers: [
        { hostname: '127.0.0.1', port: 0 },
        { hostname: '127.0.0.1', port: listener.port },
      ],
      secret: 'forest',
    })

    link.send(1, 'whisper', 'meet at the forest gate')
    for (let attempt = 0; attempt < 200 && frames.length < 3; attempt++) {
      await Bun.sleep(5)
    }

    const [hello, , sealed] = frames
    const greeting = LinkHandshake.readHello(hello ?? new Uint8Array())
    const opened =
      greeting === null || sealed === undefined
        ? null
        : handshake
            .cipher(greeting.version, greeting.dialled, answered)
            .open(sealed)

    expect<boolean>(
      Buffer.from(sealed ?? new Uint8Array()).includes('forest gate'),
    ).toBe(false)
    expect<string>(
      JSON.stringify(deserialize((opened ?? new Uint8Array(1)).subarray(1))),
    ).toContain('meet at the forest gate')
    await link.close()
    listener.stop(true)
  })

  test('turns away a dialler that speaks another version', async (): Promise<void> => {
    const port = await new TestPorts().take()
    const link = await ShardLink.open({
      id: 0,
      peers: [{ hostname: '127.0.0.1', port }],
    })
    const reply = Promise.withResolvers<number[]>()
    const old = Buffer.concat([
      Uint8Array.of(0, 0, 0, 33, 1),
      LinkHandshake.nonce(),
    ])
    const socket = await Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: {
        /**
         * Keeps the answer
         */
        data: (_: unknown, bytes: Uint8Array): void => {
          reply.resolve([...bytes])
        },
      },
    })
    socket.write(old)

    expect<number[]>(await reply.promise).toEqual([
      0,
      0,
      0,
      2,
      ...LinkHandshake.refusal('Link version does not match'),
    ])
    expect<number>(link.stats.refused).toBe(1)
    socket.end()
    await link.close()
  })
})
