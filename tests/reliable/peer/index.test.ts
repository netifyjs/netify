import { describe, expect, test } from 'bun:test'

import {
  PacketCipher,
  Receipt,
  ReliablePeer,
  type PeerOptions,
  type ReliableMessage,
} from '../../../src/reliable/index.ts'

/**
 * Decides whether the network eats a packet
 */
type Loss = (bytes: Uint8Array) => boolean

/**
 * A connected peer with the handler's defaults
 * @param options settings to change
 */
const peerOf = (options: Partial<PeerOptions> = {}): ReliablePeer => {
  const peer = new ReliablePeer(
    {
      address: { hostname: '127.0.0.1', port: 1 },
      session: 1,
      salt: 1,
      lanes: [{ delivery: 'reliable-ordered' }],
      mtu: 1200,
      window: 1024,
      keepalive: 1000,
      maxMessageSize: 256 * 1024,
      maxQueuedBytes: 64 * 1024 * 1024,
      maxResends: 64,
      congestion: false,
      maxSendRate: 0,
      pacing: true,
      ...options,
    },
    (): undefined => undefined,
  )

  peer.state = 'connected'
  return peer
}

/**
 * Runs three seconds of ticks, acking every packet that gets through
 * @param sender the peer with messages queued
 * @param receiver the peer they're for
 * @param lost what the network drops
 */
const transfer = (
  sender: ReliablePeer,
  receiver: ReliablePeer,
  lost: Loss,
): ReliableMessage[] => {
  const delivered: ReliableMessage[] = []
  const ignored: ReliableMessage[] = []

  for (let now = 1000; now < 4000; now += 10) {
    const packets: Uint8Array[] = []
    sender.pack(now, packets, false)

    for (const packet of packets) {
      if (lost(packet)) continue
      receiver.receive(packet, now, delivered)

      const acks: Uint8Array[] = []
      receiver.pack(now, acks, true)
      for (const ack of acks) sender.receive(ack, now, ignored)
    }
  }

  return delivered
}

describe('ReliablePeer', (): void => {
  test('never acks a turned away message and backs off on a dark path', (): void => {
    const sender = peerOf()
    let drops = 0
    sender.send(0, new Uint8Array(1179 * 200))
    for (let index = 0; index < 1500; index++) {
      sender.send(0, new Uint8Array(1100))
    }

    const whole = transfer(sender, peerOf(), (bytes: Uint8Array): boolean => {
      const last = bytes[13] === 0x80 && bytes[16] === 199
      if (!last || drops === 2) return false

      drops += 1
      return true
    })

    const narrow = peerOf()
    let dropped = false
    for (let index = 0; index < 3000; index++) {
      narrow.send(0, new Uint8Array(1100))
    }

    const squeezed = transfer(
      narrow,
      peerOf({ window: 256 }),
      (bytes: Uint8Array): boolean => {
        if (dropped || bytes[15] !== 5) return false

        dropped = true
        return true
      },
    )

    expect<number>(whole.length).toBe(1501)
    expect<number | undefined>(whole[0]?.content.readableBytes).toBe(1179 * 200)
    expect<number>(squeezed.length).toBe(3000)

    const dark = peerOf({ maxSendRate: 20_000 })
    let sent = 0
    for (let index = 0; index < 200; index++) {
      dark.send(0, new Uint8Array(1000))
    }

    for (let now = 1000; now < 11_000; now += 10) {
      const packets: Uint8Array[] = []
      if (dark.isDue(now)) dark.pack(now, packets, true)
      for (const packet of packets) sent += packet.length
    }

    expect<boolean>(dark.failed).toBe(false)
    expect<number>(sent).toBeLessThan(10 * 20_000 * 1.2)
  })

  test('paces fresh sends by what gets through', (): void => {
    const sender = peerOf()
    const receiver = peerOf()
    const bursts: number[] = []
    for (let index = 0; index < 2000; index++) {
      sender.send(0, new Uint8Array(1100))
    }

    for (let now = 1000; now < 1040; now += 10) {
      const packets: Uint8Array[] = []
      const acks: Uint8Array[] = []
      sender.pack(now, packets, false)
      bursts.push(packets.length)

      for (const packet of packets) {
        if (now === 1020 && packet === packets[0]) continue
        receiver.receive(packet, now, [])
        receiver.pack(now, acks, true)
      }

      for (const ack of acks) sender.receive(ack, now + 1, [])
    }

    const [first = 0, second = 0, third = 0, fourth = 0] = bursts
    expect<number>(first).toBeLessThan(40)
    expect<number>(second).toBeGreaterThan(first)
    expect<number>(third).toBeGreaterThan(second)
    expect<number>(fourth).toBeLessThan(third * 1.5)
    expect<number>(sender.snapshot().flightLimit).toBeGreaterThanOrEqual(
      64 * 1200,
    )
  })

  test('says what it made of each packet and keeps count', (): void => {
    const keys = PacketCipher.generateKeyPair()
    const salt = new Uint8Array(8)
    const sender = peerOf()
    const receiver = peerOf()
    sender.cipher = PacketCipher.derive(keys, keys.publicKey, salt, true)
    receiver.cipher = PacketCipher.derive(keys, keys.publicKey, salt, false)
    const packets: Uint8Array[] = []
    sender.send(0, 'hello')
    sender.send(0, 'again')
    sender.pack(1000, packets, false)
    const packet = packets[0] ?? new Uint8Array(0)

    const receipts = [
      receiver.receive(packet, 1000, []),
      receiver.receive(packet, 1000, []),
      receiver.receive(packet.subarray(0, packet.length - 1), 1000, []),
      peerOf().receive(new Uint8Array(13), 1000, []),
      peerOf().receive(new Uint8Array(20).fill(0x7f), 1000, []),
    ]
    const sent = sender.snapshot()
    const taken = receiver.snapshot()

    expect<number[]>(receipts).toEqual([
      Receipt.taken,
      Receipt.replayed,
      Receipt.malformed,
      Receipt.taken,
      Receipt.malformed,
    ])
    expect<number[]>([sent.packetsSent, sent.bytesSent, sent.inFlight]).toEqual(
      [1, packet.length, 2],
    )
    expect<number[]>([taken.packetsReceived, taken.bytesReceived]).toEqual([
      1,
      packet.length,
    ])
    expect<number[]>([sent.queued, sent.window, sent.rtt]).toEqual([0, 1024, 0])
  })
})
