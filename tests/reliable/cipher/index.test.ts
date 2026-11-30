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
  })
})
