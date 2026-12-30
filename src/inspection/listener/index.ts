import type {
  ConnectionProbe,
  ConnectionSource,
  ConnectionTransport,
  ProbedConnection,
} from '../connection/index.ts'
import type { ProbedThread } from '../thread/index.ts'

/**
 * What a listener has to look at
 */
export type ListenerSource<S extends ConnectionSource> = {
  /**
   * How its connection threads are doing, if it has any
   */
  readonly threads?: (() => readonly ProbedThread[]) | undefined

  /**
   * How clients connect to it
   */
  readonly transport: ConnectionTransport

  /**
   * Where it listens
   */
  readonly address: string

  /**
   * Connections that are open
   */
  readonly list: () => Iterable<S>

  /**
   * Tells its own connections from strangers
   */
  readonly has: (source: ConnectionSource) => source is S

  /**
   * Puts a connection under the glass
   * @param source the connection
   * @param isNew whether it connected since the last look
   */
  readonly build: (source: S, isNew: boolean) => ConnectionProbe<S>
}

/**
 * Every connection of one listener
 * @class
 */
export class ListenerProbe<S extends ConnectionSource = ConnectionSource> {
  /**
   * How clients connect to it
   */
  public readonly transport: ConnectionTransport

  /**
   * Where it listens
   */
  public readonly address: string

  /**
   * What there is to look at
   */
  private readonly source: ListenerSource<S>

  /**
   * Connections it knows
   */
  private readonly known: Map<S, ConnectionProbe<S>>

  /**
   * Whether it looked before
   */
  private hasLooked: boolean

  /**
   * @param source what there is to look at
   */
  public constructor(source: ListenerSource<S>) {
    this.transport = source.transport
    this.address = source.address
    this.source = source
    this.known = new Map<S, ConnectionProbe<S>>()
    this.hasLooked = false
  }

  /**
   * Every open connection
   */
  public connections(): readonly ConnectionProbe<S>[] {
    const open = new Set<S>(this.source.list())
    for (const [source, connection] of this.known) {
      if (open.has(source)) continue

      connection.end()
      this.known.delete(source)
    }

    for (const source of open) {
      if (this.known.has(source)) continue

      this.known.set(source, this.source.build(source, this.hasLooked))
    }

    this.hasLooked = true
    return [...this.known.values()]
  }

  /**
   * Counts its connections
   */
  public count(): number {
    return [...this.source.list()].length
  }

  /**
   * How one connection is doing, or null for a stranger
   * @param source the connection
   */
  public describe(source: ConnectionSource): ProbedConnection | null {
    if (!this.source.has(source)) return null

    const known = this.known.get(source)
    if (known !== undefined) return known.read(0)

    const connection = this.source.build(source, false)
    const read = connection.read(0)
    connection.end()
    return read
  }

  /**
   * How the threads that hold its connections are doing
   */
  public threads(): readonly ProbedThread[] {
    return this.source.threads?.() ?? []
  }

  /**
   * Lets go of every connection
   */
  public end(): void {
    for (const connection of this.known.values()) connection.end()
    this.known.clear()
    this.hasLooked = false
  }

  /**
   * An address and port as text
   * @param hostname the address
   * @param port the port, or 0
   */
  public static join(hostname: string, port: number): string {
    if (port === 0 || hostname === '') return hostname

    return hostname.includes(':')
      ? `[${hostname}]:${String(port)}`
      : `${hostname}:${String(port)}`
  }
}
