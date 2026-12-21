import { describe, expect, test } from 'bun:test'

import { KeyExchange, PacketCipher } from '../../../src/reliable/index.ts'

describe('PacketCipher', (): void => {
  test('opens each packet once however late a copy turns up', (): void => {
    const client = new KeyExchange(KeyExchange.generateKeyPair())
    const server = new KeyExchange(KeyExchange.generateKeyPair())
    const salt = new Uint8Array(8)
    const sender = client.derive(server.publicKey, salt, true)
    const receiver = server.derive(client.publicKey, salt, false)
    const packet = new Uint8Array(20).fill(3)

    const first = sender.seal(packet)
    const late = sender.seal(packet)
    const newer = sender.seal(packet)
    const opened = [first, newer, late, late, first].map(
      (sealed: Uint8Array): boolean => receiver.open(sealed) !== null,
    )
    for (let index = 0; index < 5000; index++) {
      receiver.open(sender.seal(packet))
    }

    expect<number | undefined>(receiver.open(sender.seal(packet))?.length).toBe(
      7,
    )
    expect<boolean[]>(opened).toEqual([true, true, true, false, false])
    expect<Uint8Array | null>(receiver.open(newer)).toBeNull()

    const fresh = sender.seal(packet)
    const tampered = fresh.slice()
    tampered[tampered.length - 1] = (tampered[tampered.length - 1] ?? 0) ^ 1
    const replaysBefore = receiver.replays

    expect<Uint8Array | null>(receiver.open(tampered)).toBeNull()
    expect<number>(receiver.replays).toBe(replaysBefore)
    expect<Uint8Array | null>(receiver.open(fresh)).not.toBeNull()

    const overflow = fresh.slice()
    overflow[13] = 0x20
    expect<Uint8Array | null>(receiver.open(overflow)).toBeNull()
    expect<number>(receiver.replays).toBe(replaysBefore + 1)

    const highOverflow = fresh.slice()
    highOverflow[16] = 1
    expect<Uint8Array | null>(receiver.open(highOverflow)).toBeNull()
    expect<number>(receiver.replays).toBe(replaysBefore + 2)

    const lowLimit = fresh.slice()
    lowLimit[13] = 0
    lowLimit[14] = 0
    lowLimit[15] = 0
    lowLimit[16] = 0
    lowLimit[17] = 0xff
    lowLimit[18] = 0xff
    lowLimit[19] = 0xff
    lowLimit[20] = 0xff
    expect<Uint8Array | null>(receiver.open(lowLimit)).toBeNull()
    expect<number>(receiver.replays).toBe(replaysBefore + 3)

    expect<number>(PacketCipher.maxCounter).toBe(0xffff_ffff)
    const ceiling = client.derive(server.publicKey, salt, true)
    const ceilingReceiver = server.derive(client.publicKey, salt, false)
    ;(ceiling as unknown as { counter: number }).counter =
      PacketCipher.maxCounter - 1
    const lastValid = ceiling.seal(packet)
    expect<Uint8Array | null>(ceilingReceiver.open(lastValid)).not.toBeNull()
    expect<() => Uint8Array>((): Uint8Array => ceiling.seal(packet)).toThrow(
      'Packet counter is exhausted',
    )

    expect<() => PacketCipher>((): PacketCipher =>
      client.derive(new Uint8Array(16), salt, true),
    ).toThrow('Key exchange failed')
    expect<() => KeyExchange>(
      (): KeyExchange =>
        new KeyExchange({
          publicKey: client.publicKey,
          privateKey: new Uint8Array(3),
        }),
    ).toThrow('Key pair is invalid')
  })
})
