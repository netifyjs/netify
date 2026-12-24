import { describe, expect, test } from 'bun:test'

import {
  type OutboundEvents,
  type OutboundLimits,
  QueueFullError,
} from '../../../src/channel/index.ts'
import {
  type TopicPublisher,
  WebSocketOutbound,
  type WebSocketSink,
  WebSocketTopics,
} from '../../../src/websocket/index.ts'

/**
 * A native socket that answers sends from a script
 * @class
 */
class ScriptedSocket implements WebSocketSink, TopicPublisher {
  /**
   * 1 while open
   */
  public readyState: number

  /**
   * Bytes Bun pretends to hold
   */
  public buffered: number

  /**
   * Messages Bun took, in order
   */
  public readonly sent: (Uint8Array | string)[]

  /**
   * Status for each send, 1 once it runs out
   */
  public readonly script: number[]

  /**
   * Topics Bun has it on
   */
  public readonly topics: Set<string>

  /**
   * Times Bun was asked how much it holds
   */
  public checks: number

  /**
   * Open, empty and taking everything
   */
  public constructor() {
    this.readyState = 1
    this.buffered = 0
    this.sent = []
    this.script = []
    this.topics = new Set<string>()
    this.checks = 0
  }

  /**
   * Takes or refuses as scripted
   * @param bytes the message
   */
  public sendBinary(bytes: Uint8Array): number {
    return this.take(bytes)
  }

  /**
   * Takes or refuses as scripted
   * @param text the message
   */
  public sendText(text: string): number {
    return this.take(text)
  }

  /**
   * Pings always go
   */
  public ping(): number {
    return 1
  }

  /**
   * Pongs always go
   */
  public pong(): number {
    return 1
  }

  /**
   * Closes straight away
   */
  public close(): void {
    this.readyState = 3
  }

  /**
   * Runs the sends
   * @param callback does the sends
   */
  public cork(callback: () => void): unknown {
    callback()
    return undefined
  }

  /**
   * Joins a topic
   * @param topic the topic
   */
  public subscribe(topic: string): boolean {
    this.topics.add(topic)
    return true
  }

  /**
   * Leaves a topic
   * @param topic the topic
   */
  public unsubscribe(topic: string): boolean {
    return this.topics.delete(topic)
  }

  /**
   * Bytes Bun pretends to hold
   */
  public getBufferedAmount(): number {
    this.checks += 1
    return this.buffered
  }

  /**
   * Hands a publish to the socket if Bun has it on the topic
   * @param topic the topic
   * @param message what was published
   */
  public publish(topic: string, message: Uint8Array | string): number {
    if (!this.topics.has(topic)) return 0

    return this.take(message)
  }

  /**
   * Keeps the message unless the script refuses it
   * @param message what was sent
   */
  private take(message: Uint8Array | string): number {
    const status = this.script.shift() ?? 1
    if (status !== 0 || message.length === 0) this.sent.push(message)

    return status
  }
}

/**
 * Small limits so tests hit them quickly
 */
const limits: OutboundLimits = {
  /**
   * Unwritable past this
   */
  highWaterMark: 64,
  /**
   * Writable again below this
   */
  lowWaterMark: 32,
  /**
   * Fails past this
   */
  maxPendingBytes: 256,
  /**
   * No delay
   */
  flushDelay: 0,
}

/**
 * Builds an outbound on a scripted socket and records what it reports
 * @param socket the scripted socket
 * @param topics shared topic bookkeeping
 * @param flushDelay milliseconds a flush waits
 */
const build = (
  socket: ScriptedSocket,
  topics: WebSocketTopics = new WebSocketTopics(1024, WebSocketOutbound.settle),
  flushDelay = 0,
): {
  outbound: WebSocketOutbound
  failures: Error[]
  writability: boolean[]
} => {
  const failures: Error[] = []
  const writability: boolean[] = []
  const events: OutboundEvents = {
    /**
     * Notes each change
     * @param writable which way it went
     */
    writability: (writable: boolean): void => {
      writability.push(writable)
    },
    /**
     * Notes each failure
     * @param error what went wrong
     */
    failed: (error: Error): void => {
      failures.push(error)
    },
  }

  return {
    outbound: new WebSocketOutbound(
      socket,
      topics,
      { ...limits, flushDelay },
      events,
    ),
    failures,
    writability,
  }
}

describe('WebSocketOutbound', (): void => {
  test('stops where Bun pushes back, retries a dropped message and hands over the same arrays', async (): Promise<void> => {
    const socket = new ScriptedSocket()
    const { outbound, writability } = build(socket)
    const messages = [Uint8Array.of(1), Uint8Array.of(2), Uint8Array.of(3)]
    socket.script.push(1, -1)

    for (const message of messages) outbound.write(message)
    outbound.write('four')
    outbound.flush()
    await Bun.sleep(0)
    const first = socket.sent.length
    socket.script.push(0)
    outbound.drain()
    const refused = socket.sent.length
    outbound.drain()

    expect<number>(first).toBe(2)
    expect<number>(refused).toBe(2)
    expect<(Uint8Array | string)[]>(socket.sent).toEqual([...messages, 'four'])
    expect<boolean>(socket.sent[0] === messages[0]).toBe(true)
    expect<boolean[]>(writability).toEqual([false, true])
    expect<number>(outbound.pendingBytes).toBe(0)
  })

  test('lets go of a sent message while later ones still wait', async (): Promise<void> => {
    const socket = new ScriptedSocket()
    const { outbound } = build(socket)
    socket.script.push(1, -1)
    const reference = ((): WeakRef<Uint8Array> => {
      const big = new Uint8Array(100)
      outbound.write(big)
      return new WeakRef<Uint8Array>(big)
    })()
    outbound.write(Uint8Array.of(1))
    outbound.write(Uint8Array.of(2))
    outbound.flush()
    outbound.send()
    socket.sent.length = 0

    await Bun.sleep(0)
    Bun.gc(true)

    expect<number>(outbound.pendingBytes).toBe(1)
    expect<Uint8Array | undefined>(reference.deref()).toBeUndefined()
  })

  test('fails the channel past maxPendingBytes, publishes included', (): void => {
    const socket = new ScriptedSocket()
    const topics = new WebSocketTopics(1024, WebSocketOutbound.settle)
    const { outbound, failures } = build(socket, topics)
    outbound.subscribe('room')
    socket.script.push(-1)

    outbound.write(new Uint8Array(200))
    outbound.flush()
    outbound.send()
    outbound.write(new Uint8Array(200))
    topics.publish(socket, 'room', new Uint8Array(100), null)

    expect<boolean>(outbound.isParked).toBe(true)
    expect<Error[]>(failures).toEqual([new QueueFullError()])
  })

  test('parks a subscriber Bun holds past its limit and hands it back once it drains', (): void => {
    const socket = new ScriptedSocket()
    const topics = new WebSocketTopics(1024, WebSocketOutbound.settle)
    const { outbound } = build(socket, topics)
    outbound.subscribe('room')

    socket.buffered = 2048
    socket.script.push(-1)
    topics.publish(socket, 'room', 'one', null)
    const parked = outbound.isParked
    topics.publish(socket, 'room', 'two', null)
    const counted = topics.count('room')
    socket.buffered = 0
    outbound.drain()

    expect<boolean>(parked).toBe(true)
    expect<number>(counted).toBe(1)
    expect<(Uint8Array | string)[]>(socket.sent).toEqual(['one', 'two'])
    expect<boolean>(outbound.isParked).toBe(false)
    expect<boolean>(socket.topics.has('room')).toBe(true)
  })

  test('keeps held publishes behind writes made after a drain', (): void => {
    const socket = new ScriptedSocket()
    const topics = new WebSocketTopics(
      1024,
      WebSocketOutbound.settle,
      4096,
      1000,
    )
    const { outbound } = build(socket, topics, 1000)
    outbound.subscribe('room')
    socket.script.push(-1)
    outbound.write('one')
    outbound.flush()
    outbound.send()

    topics.publish(socket, 'room', 'two', null)
    outbound.drain()
    outbound.write('three')
    outbound.flush()
    topics.publish(socket, 'room', 'four', null)
    outbound.send()
    outbound.fail(new Error('Channel is closed'))

    expect<(Uint8Array | string)[]>(socket.sent).toEqual([
      'one',
      'two',
      'three',
      'four',
    ])
  })

  test('checks a backed up topic once a tick unless Bun could reach its ceiling', async (): Promise<void> => {
    const publisher = new ScriptedSocket()
    const socket = new ScriptedSocket()
    const topics = new WebSocketTopics(1024, WebSocketOutbound.settle, 4096)
    const { outbound } = build(socket, topics)
    outbound.subscribe('room')
    socket.buffered = 2048

    for (let index = 0; index < 100; index++) {
      topics.publish(publisher, 'room', Uint8Array.of(index), null)
    }

    const deferred = !outbound.isParked
    await Promise.resolve()
    const checks = socket.checks
    const parked = outbound.isParked
    socket.buffered = 0
    outbound.drain()
    const unparked = !outbound.isParked
    socket.buffered = 2048
    topics.publish(publisher, 'room', new Uint8Array(4096), null)

    expect<boolean>(deferred).toBe(true)
    expect<number>(checks).toBe(1)
    expect<boolean>(parked).toBe(true)
    expect<boolean>(unparked).toBe(true)
    expect<boolean>(outbound.isParked).toBe(true)
  })

  test('flushes empty writes, bounds them and counts UTF-8 string bytes', async (): Promise<void> => {
    const socket = new ScriptedSocket()
    const { outbound } = build(socket)
    socket.script.push(0, 0)

    outbound.write(new Uint8Array(0))
    outbound.write('')
    outbound.flush()
    await outbound.flushed()

    expect<number>(socket.sent.length).toBe(2)
    expect<number>(outbound.pendingBytes).toBe(0)
    expect<number>(outbound.writtenBytes).toBe(0)

    const flooded = new ScriptedSocket()
    const capped = build(flooded)
    for (let index = 0; index <= limits.maxPendingBytes; index++) {
      capped.outbound.write(new Uint8Array(0))
    }

    expect<Error[]>(capped.failures).toEqual([new QueueFullError()])

    const unicode = new ScriptedSocket()
    const multibyte = build(unicode)
    multibyte.outbound.write('🚀'.repeat(70))

    expect<Error[]>(multibyte.failures).toEqual([new QueueFullError()])
  })
})
