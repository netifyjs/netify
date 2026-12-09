import { describe, expect, test } from 'bun:test'

import { PacketCipher } from '../../../src/reliable/index.ts'

describe('PacketCipher', (): void => {
  test('opens each packet once however late a copy turns up', (): void => {
    const client = PacketCipher.generateKeyPair()
    const server = PacketCipher.generateKeyPair()
    const salt = new Uint8Array(8)
    const sender = PacketCipher.derive(client, server.publicKey, salt, true)
    const receiver = PacketCipher.derive(server, client.publicKey, salt, false)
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

    expect<() => PacketCipher>((): PacketCipher =>
      PacketCipher.derive(client, new Uint8Array(16), salt, true),
    ).toThrow('Key exchange failed')
  })
})
