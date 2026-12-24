import type { Channel } from '../../channel/connection/index.ts'
import { HandlerMask } from '../../channel/context/mask/index.ts'
import type { Pipeline } from '../../channel/pipeline/chain/index.ts'
import type { ReliablePeer } from '../../reliable/peer/peer/index.ts'
import { ByteJournal, type ProbedBytes } from '../journal/index.ts'
import { InboundTap } from '../tap/inbound/index.ts'

/**
 * How a connection gets here
 */
export type ConnectionTransport = 'tcp' | 'unix' | 'websocket' | 'udp'

/**
 * Whatever sits behind a connection
 */
export type ConnectionSource = Channel | ReliablePeer

/**
 * How one connection is doing
 */
export type ProbedConnection = {
  /**
   * Number no other connection in the process has
   */
  readonly id: number

  /**
   * What to call it, or null
   */
  readonly name: string | null

  /**
   * Where it comes from, or empty
   */
  readonly address: string

  /**
   * How it gets here
   */
  readonly transport: ConnectionTransport

  /**
   * Bytes received a second
   */
  readonly received: number

  /**
   * Bytes sent a second
   */
  readonly sent: number

  /**
   * Bytes received in all
   */
  readonly totalReceived: number

  /**
   * Bytes sent in all
   */
  readonly totalSent: number

  /**
   * Bytes waiting to go out, or messages on reliable UDP
   */
  readonly waiting: number

  /**
   * Round trip in ms, or null
   */
  readonly rtt: number | null

  /**
   * Whether reads are held back
   */
  readonly isPaused: boolean

  /**
   * Connection thread that holds it, or null
   */
  readonly thread: number | null
}

/**
 * One handler of a pipeline
 */
export type ProbedHandler = {
  /**
   * Name it was added under
   */
  readonly name: string

  /**
   * Name of its class
   */
  readonly type: string

  /**
   * Whether it sees what comes in
   */
  readonly reads: boolean

  /**
   * Whether it sees what goes out
   */
  readonly writes: boolean
}

/**
 * Bytes so far both ways
 */
export type ByteTotals = {
  /**
   * Bytes received
   */
  readonly received: number

  /**
   * Bytes sent
   */
  readonly sent: number
}

/**
 * One connection up close
 * @class
 */
export abstract class ConnectionProbe<
  S extends ConnectionSource = ConnectionSource,
> {
  /**
   * Number for the next one
   */
  private static next = 1

  /**
   * Number no other connection in the process has
   */
  public readonly id: number

  /**
   * What sits behind it
   */
  public readonly source: S

  /**
   * How it gets here
   */
  private readonly transport: ConnectionTransport

  /**
   * What to call it, or null
   */
  private readonly namer: ((source: S) => string | null) | null

  /**
   * Totals at the last reading
   */
  private last: ByteTotals

  /**
   * Where its bytes are written down, or null
   */
  private journal: ByteJournal | null

  /**
   * @param source what sits behind it
   * @param transport how it gets here
   * @param namer what to call it, or null
   * @param last totals to count from
   */
  protected constructor(
    source: S,
    transport: ConnectionTransport,
    namer: ((source: S) => string | null) | null,
    last: ByteTotals,
  ) {
    this.id = ConnectionProbe.next++
    this.source = source
    this.transport = transport
    this.namer = namer
    this.last = last
    this.journal = null
  }

  /**
   * How it's doing since the last reading
   * @param scale what to multiply counts by
   */
  public read(scale: number): ProbedConnection {
    const { last } = this
    const totals = this.totals()
    this.last = totals

    return {
      id: this.id,
      name: this.name(),
      transport: this.transport,
      received: (totals.received - last.received) * scale,
      sent: (totals.sent - last.sent) * scale,
      totalReceived: totals.received,
      totalSent: totals.sent,
      ...this.state(),
    }
  }

  /**
   * Its handlers, socket end first
   */
  public handlers(): ProbedHandler[] {
    const { bits, shared } = HandlerMask
    return this.pipeline.names().flatMap((name: string): ProbedHandler[] => {
      const handler = this.pipeline.get(name)
      if (handler === null || handler instanceof InboundTap) return []

      const mask = shared.of(handler)
      return [
        {
          name,
          type: handler.constructor.name,
          reads: (mask & bits.channelRead) !== 0,
          writes: (mask & bits.write) !== 0,
        },
      ]
    })
  }

  /**
   * Starts writing down its bytes
   */
  public tap(): void {
    if (this.journal !== null) return

    this.journal = new ByteJournal()
    this.attach(this.journal)
  }

  /**
   * Stops writing down its bytes
   */
  public untap(): void {
    if (this.journal === null) return

    this.journal = null
    this.detach()
  }

  /**
   * Lets go of the connection
   */
  public end(): void {
    this.untap()
  }

  /**
   * Its last bytes both ways, newest first
   */
  public get bytes(): readonly ProbedBytes[] {
    return this.journal?.recent ?? []
  }

  /**
   * Name of its tap in the pipeline
   */
  protected get tapName(): string {
    return `${InboundTap.handlerName}:${String(this.id)}`
  }

  /**
   * Handlers it runs through
   */
  protected abstract get pipeline(): Pipeline

  /**
   * Bytes so far
   */
  protected abstract totals(): ByteTotals

  /**
   * Everything else about it right now
   */
  protected abstract state(): Pick<
    ProbedConnection,
    'address' | 'waiting' | 'rtt' | 'isPaused' | 'thread'
  >

  /**
   * Sends its bytes to a journal
   * @param journal where they're written down
   */
  protected abstract attach(journal: ByteJournal): void

  /**
   * Takes the journal out again
   */
  protected abstract detach(): void

  /**
   * What the server calls it, or null
   */
  private name(): string | null {
    try {
      return this.namer?.(this.source) ?? null
    } catch (error) {
      return `nameOf threw ${error instanceof Error ? error.message : String(error)}`
    }
  }
}
