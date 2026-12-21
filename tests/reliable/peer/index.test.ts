import { describe, expect, test } from 'bun:test'

import {
  KeyExchange,
  Lane,
  Receipt,
  ReliablePeer,
  SendQueueFullError,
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
      cipher: null,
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

/**
 * A one way link with a fixed rate, a short queue and some random loss
 */
type Link = {
  /**
   * Bytes it carries per ms
   */
  readonly rate: number

  /**
   * Bytes it holds before dropping
   */
  readonly queue: number

  /**
   * Ms each packet takes once it's through
   */
  readonly delay: number

  /**
   * Share of packets lost at random
   */
  readonly loss: number

  /**
   * Ms in at which the rate doubles
   */
  readonly doublesAt: number
}

/**
 * How a trip across a link went
 */
type Crossing = {
  /**
   * Messages that arrived
   */
  readonly delivered: number

  /**
   * Packets in the sender's first burst
   */
  readonly firstBurst: number

  /**
   * Messages the sender had to send again
   */
  readonly resends: number

  /**
   * Where the sender's flight limit ended up
   */
  readonly flightLimit: number

  /**
   * Where it was as the rate doubled
   */
  readonly earlierLimit: number
}

/**
 * Sends 3000 messages across a link
 * @param sender the peer sending
 * @param receiver the peer they're for
 * @param link what's in between
 */
const cross = (
  sender: ReliablePeer,
  receiver: ReliablePeer,
  link: Link,
): Crossing => {
  const delivered: ReliableMessage[] = []
  const forward: [number, Uint8Array][] = []
  const back: [number, Uint8Array][] = []
  let freeAt = 0
  let seed = 1
  let firstBurst = 0
  let earlierLimit = 0
  for (let index = 0; index < 3000; index++) {
    sender.send(0, new Uint8Array(1100))
  }

  for (let now = 1000; delivered.length < 3000 && now < 61_000; now++) {
    const acks: Uint8Array[] = []
    while ((forward[0]?.[0] ?? Infinity) <= now) {
      receiver.receive(
        forward.shift()?.[1] ?? new Uint8Array(0),
        now,
        delivered,
      )
      receiver.pack(now, acks, true)
    }

    for (const ack of acks) back.push([now + link.delay, ack])
    while ((back[0]?.[0] ?? Infinity) <= now) {
      sender.receive(back.shift()?.[1] ?? new Uint8Array(0), now, [])
    }

    const packets: Uint8Array[] = []
    const rate = now - 1000 < link.doublesAt ? link.rate : link.rate * 2
    sender.pack(now, packets, false)
    if (now === 1000) firstBurst = packets.length
    if (now - 1000 === link.doublesAt) {
      earlierLimit = sender.snapshot().flightLimit
    }

    for (const packet of packets) {
      seed = (seed * 16_807) % 2_147_483_647
      const waiting = Math.max(0, freeAt - now) * rate
      if (seed / 2_147_483_647 < link.loss || waiting > link.queue) continue

      freeAt = Math.max(freeAt, now) + packet.length / rate
      forward.push([freeAt + link.delay, packet])
    }
  }

  return {
    delivered: delivered.length,
    firstBurst,
    resends: sender.stats.resends,
    flightLimit: sender.snapshot().flightLimit,
    earlierLimit,
  }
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

  test('holds to what a bottleneck delivers through random loss', (): void => {
    const narrow = cross(peerOf(), peerOf(), {
      rate: 1000,
      queue: 40_000,
      delay: 10,
      loss: 0,
      doublesAt: Infinity,
    })
    const shallow = cross(peerOf(), peerOf(), {
      rate: 1000,
      queue: 6000,
      delay: 25,
      loss: 0,
      doublesAt: Infinity,
    })
    const faster = cross(peerOf(), peerOf(), {
      rate: 1000,
      queue: 40_000,
      delay: 25,
      loss: 0,
      doublesAt: 1500,
    })
    const lossy = cross(peerOf(), peerOf(), {
      rate: 100_000,
      queue: 4_000_000,
      delay: 10,
      loss: 0.05,
      doublesAt: Infinity,
    })

    expect<number[]>([
      narrow.delivered,
      shallow.delivered,
      faster.delivered,
      lossy.delivered,
    ]).toEqual([3000, 3000, 3000, 3000])
    expect<number>(narrow.firstBurst).toBeLessThan(40)
    expect<number>(narrow.resends).toBeLessThan(300)
    expect<number>(narrow.flightLimit).toBeLessThan(60 * 1200)
    expect<number>(shallow.resends).toBeLessThan(450)
    expect<number>(faster.flightLimit).toBeGreaterThan(
      faster.earlierLimit * 1.2,
    )
    expect<number>(lossy.flightLimit).toBeGreaterThan(300 * 1200)
  })

  test('counts every queued message toward the cap, however small', (): void => {
    const sender = peerOf({ maxQueuedBytes: 1000 * (1 + Lane.messageOverhead) })
    for (let index = 0; index < 1000; index++) {
      sender.send(0, Uint8Array.of(index & 0xff))
    }

    const over = (): void => {
      sender.send(0, Uint8Array.of(1))
    }

    expect<() => void>(over).toThrow(SendQueueFullError)
    expect<number>(
      transfer(sender, peerOf(), (): boolean => false).length,
    ).toBe(1000)
    expect<number>(sender.snapshot().queued).toBe(0)
    expect<() => void>(over).not.toThrow()
  })

  test('acks packets that turn up far out of order', (): void => {
    const sender = peerOf({ pacing: false })
    const receiver = peerOf()
    const packets: Uint8Array[] = []
    const acks: Uint8Array[] = []
    for (let index = 0; index < 200; index++) {
      sender.send(0, new Uint8Array(1100))
    }

    sender.pack(1000, packets, false)
    for (const packet of packets.reverse()) {
      receiver.receive(packet, 1001, [])
      receiver.pack(1001, acks, true)
    }

    for (const ack of acks) sender.receive(ack, 1002, [])

    expect<number>(packets.length).toBe(200)
    expect<number>(sender.snapshot().inFlight).toBe(0)
  })

  test('says what it made of each packet and keeps count', (): void => {
    const exchange = new KeyExchange(KeyExchange.generateKeyPair())
    const salt = new Uint8Array(8)
    const sender = peerOf({
      cipher: exchange.derive(exchange.publicKey, salt, true),
    })
    const receiver = peerOf({
      cipher: exchange.derive(exchange.publicKey, salt, false),
    })
    const packets: Uint8Array[] = []
    sender.send(0, 'hello')
    sender.send(0, 'again')
    sender.pack(1000, packets, false)
    const packet = packets[0] ?? new Uint8Array(0)
    const forged = packet.slice(0, packet.length - 1)
    forged[20] = 1

    const receipts = [
      receiver.receive(packet, 1000, []),
      receiver.receive(packet, 1000, []),
      receiver.receive(forged, 1000, []),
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

  test('applies per-lane queue caps, resend caps, priority order and inbound packet rate limits', (): void => {
    const sender = peerOf({
      /**
       * Lane 0 low priority with tight queue cap, lane 1 high priority with tight resend cap
       */
      lanes: [
        {
          delivery: 'reliable-ordered',
          maxQueuedBytes: 1 + Lane.messageOverhead,
          priority: 1,
        },
        {
          delivery: 'reliable-ordered',
          maxResends: 2,
          priority: 10,
        },
      ],
      /**
       * Limit send rate so only one message fits initially
       */
      pacing: false,
    })

    sender.send(0, Uint8Array.of(0x0a))
    expect<() => void>((): void => {
      sender.send(0, Uint8Array.of(0x0b))
    }).toThrow('Send queue is full')

    sender.send(1, Uint8Array.of(0x1f))
    const packets: Uint8Array[] = []
    sender.pack(1000, packets, false)

    const receiver = peerOf({
      /**
       * Same lane delivery layout
       */
      lanes: [
        { delivery: 'reliable-ordered' },
        { delivery: 'reliable-ordered' },
      ],
    })
    const delivered: ReliableMessage[] = []
    for (const packet of packets) {
      receiver.receive(packet, 1000, delivered)
    }

    expect<number[]>(
      delivered.map((message: ReliableMessage): number => message.lane),
    ).toEqual([1, 0])

    sender.pack(1500, [], false)
    expect<boolean>(sender.failed).toBe(false)
    sender.pack(2500, [], false)
    expect<boolean>(sender.failed).toBe(true)

    const source = peerOf({ pacing: false })
    const throttled = peerOf({ maxPacketsPerSecond: 2 })
    const burst: Uint8Array[] = []
    for (let index = 0; index < 4; index++) {
      source.send(0, new Uint8Array(1100))
    }

    source.pack(1000, burst, false)
    const receipts = burst.map((packet: Uint8Array): number =>
      throttled.receive(packet, 1000, []),
    )
    expect<number[]>(receipts).toEqual([
      Receipt.taken,
      Receipt.taken,
      Receipt.refused,
      Receipt.refused,
    ])

    const exchange = new KeyExchange(KeyExchange.generateKeyPair())
    const salt = new Uint8Array(8)
    const authSender = peerOf({
      pacing: false,
      cipher: exchange.derive(exchange.publicKey, salt, true),
    })
    const authReceiver = peerOf({
      maxPacketsPerSecond: 2,
      cipher: exchange.derive(exchange.publicKey, salt, false),
    })
    const sealed: Uint8Array[] = []
    authSender.send(0, 'legit-1')
    authSender.pack(1000, sealed, false)
    authSender.send(0, 'legit-2')
    authSender.pack(1000, sealed, false)

    const spoofed = (sealed[0] ?? new Uint8Array(0)).slice()
    spoofed[spoofed.length - 1] =
      ((spoofed[spoofed.length - 1] ?? 0) ^ 0xff) & 0xff
    for (let index = 0; index < 10; index++) {
      expect<number>(authReceiver.receive(spoofed, 1000, [])).toBe(
        Receipt.malformed,
      )
    }

    expect<number>(
      authReceiver.receive(sealed[0] ?? new Uint8Array(0), 1000, []),
    ).toBe(Receipt.taken)
    expect<number>(
      authReceiver.receive(sealed[1] ?? new Uint8Array(0), 1000, []),
    ).toBe(Receipt.taken)
  })

  test('shrugs off forged packets and drops the peer only past a cap', (): void => {
    const exchange = new KeyExchange(KeyExchange.generateKeyPair())
    const salt = new Uint8Array(8)
    const sender = peerOf({
      cipher: exchange.derive(exchange.publicKey, salt, true),
    })
    const receiver = peerOf({
      cipher: exchange.derive(exchange.publicKey, salt, false),
    })
    const strict = peerOf({
      maxAuthFailures: 5,
      cipher: exchange.derive(exchange.publicKey, salt, false),
    })
    const packets: Uint8Array[] = []
    sender.send(0, 'hello')
    sender.pack(1000, packets, false)
    const packet = packets[0] ?? new Uint8Array(0)
    const forged = packet.with(packet.length - 1, (packet.at(-1) ?? 0) ^ 0xff)

    const receipts = new Set<number>()
    for (let index = 0; index < 1000; index++) {
      receipts.add(receiver.receive(forged, 1000, []))
    }

    for (let index = 0; index < 5; index++) strict.receive(forged, 1000, [])

    expect<number[]>([...receipts]).toEqual([Receipt.malformed])
    expect<number>(receiver.receive(packet, 1000, [])).toBe(Receipt.taken)
    expect<boolean[]>([receiver.authFailed, strict.authFailed]).toEqual([
      false,
      true,
    ])
  })

  test('acks everything that came in while it could not send', (): void => {
    const sender = peerOf({ pacing: false, window: 4096 })
    const receiver = peerOf({ window: 4096 })
    const inFlight: number[] = []

    for (const count of [33, 120, 3000]) {
      const packets: Uint8Array[] = []
      const acks: Uint8Array[] = []
      for (let index = 0; index < count; index++) {
        sender.send(0, new Uint8Array(1100))
      }

      sender.pack(1000, packets, false)
      for (const [index, packet] of packets.entries()) {
        if (index !== 40) receiver.receive(packet, 1001, [])
      }

      receiver.pack(1002, acks, true)
      for (const ack of acks) sender.receive(ack, 1003, [])
      inFlight.push(sender.snapshot().inFlight)

      receiver.receive(packets[40] ?? new Uint8Array(0), 1004, [])
      receiver.pack(1004, acks, true)
      for (const ack of acks) sender.receive(ack, 1005, [])
    }

    expect<number[]>(inFlight).toEqual([0, 1, 1])
    expect<number>(sender.snapshot().inFlight).toBe(0)
  })

  test('settles the congestion window near what the link carries', (): void => {
    const crossing = cross(
      peerOf({ pacing: false, congestion: true }),
      peerOf(),
      {
        rate: 1000,
        queue: 40_000,
        delay: 25,
        loss: 0,
        doublesAt: Infinity,
      },
    )

    expect<number>(crossing.delivered).toBe(3000)
    expect<number>(crossing.resends).toBeLessThan(300)
  })
})
