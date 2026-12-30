import { RuntimeBytesHelper } from '../../../runtime/bytes/index.ts'
import type { HandlerContext } from '../../../channel/context/index.ts'
import type { PacketAddress } from '../../../udp/packet/index.ts'
import type { PacketCipher } from '../../cipher/index.ts'
import {
  connectPacket,
  isOurs,
  keySalt,
  readUint32,
  refusalMessage,
} from '../../handshake/index.ts'
import {
  PacketKind,
  acceptSize,
  acceptTerms,
  challengeSize,
  cookieSize,
  keySize,
  refuseSize,
} from '../../packet/index.ts'
import type { PeerEngine, ReliablePeer } from '../../peer/index.ts'
import type { PeerRegistry } from '../../registry/index.ts'
import { Terms } from '../../terms/index.ts'
import type { HandlerCounters } from '../counters/index.ts'
import { PeerFactory } from '../factory/index.ts'
import type { Handshake } from '../handshake/index.ts'
import type { PeerLifecycle } from '../lifecycle/index.ts'
import type { PeerScheduler } from '../scheduler/index.ts'
import type { HandlerSettings } from '../settings/index.ts'
import type { PacketTransport } from '../transport/index.ts'

/**
 * Client-side connect retry, cookie reply, server key verification and acceptance
 * @class
 */
export class ClientHandshake implements Handshake {
  /**
   * How often a client repeats its connect packet
   */
  public static readonly connectInterval: number = 100

  /**
   * The client's peer for the server, or null
   */
  public server: PeerEngine | null

  /**
   * Resolved handler settings
   */
  private readonly settings: HandlerSettings

  /**
   * Limits offered in the handshake
   */
  private readonly terms: Terms

  /**
   * Active peer registry
   */
  private readonly registry: PeerRegistry

  /**
   * Outbound packet writer
   */
  private readonly transport: PacketTransport

  /**
   * Shared drop and refusal counters
   */
  private readonly counters: HandlerCounters

  /**
   * Brings the server's peer in and lets it go
   */
  private readonly lifecycle: PeerLifecycle

  /**
   * Peer tick and flush scheduler
   */
  private readonly scheduler: PeerScheduler

  /**
   * Factory for server peers
   */
  private readonly factory: PeerFactory

  /**
   * Cookie from the server, or null
   */
  private cookie: Uint8Array | null

  /**
   * Timestamp the server issued the cookie
   */
  private cookieTime: number

  /**
   * Timestamp the client started connecting
   */
  private connectStartedAt: number

  /**
   * Timestamp the client last sent a connect packet
   */
  private lastConnectAt: number

  /**
   * Settles on connect or give up
   */
  private readonly connecting: PromiseWithResolvers<ReliablePeer>

  /**
   * Fresh client handshake controller
   * @param settings resolved handler settings
   * @param terms local handshake limits
   * @param registry active peer registry
   * @param transport outbound packet writer
   * @param counters shared drop and refusal counters
   * @param lifecycle brings peers in and lets them go
   * @param scheduler peer tick and flush scheduler
   * @param factory peer builder
   */
  public constructor(
    settings: HandlerSettings,
    terms: Terms,
    registry: PeerRegistry,
    transport: PacketTransport,
    counters: HandlerCounters,
    lifecycle: PeerLifecycle,
    scheduler: PeerScheduler,
    factory: PeerFactory,
  ) {
    this.settings = settings
    this.terms = terms
    this.registry = registry
    this.transport = transport
    this.counters = counters
    this.lifecycle = lifecycle
    this.scheduler = scheduler
    this.factory = factory
    this.server = null
    this.cookie = null
    this.cookieTime = 0
    this.connectStartedAt = 0
    this.lastConnectAt = 0
    this.connecting = Promise.withResolvers<ReliablePeer>()
    void this.connecting.promise.catch((): undefined => undefined)
  }

  /**
   * Resolves with the server's peer
   */
  public get connected(): Promise<ReliablePeer> {
    return this.connecting.promise
  }

  /**
   * Gives up on connecting for good
   * @param error why
   */
  public stop(error: Error): void {
    this.connecting.reject(error)
  }

  /**
   * Sends the first connect packet
   * @param context pipeline slot to reply from
   */
  public start(context: HandlerContext): void {
    const server = this.settings.server
    if (server === null) return

    const engine = this.factory.create(
      server,
      0,
      PeerFactory.random(),
      this.terms,
      null,
    )
    this.server = engine
    this.registry.add(engine)
    this.connectStartedAt = performance.now()
    this.sendConnect(context, engine, this.connectStartedAt)
  }

  /**
   * Repeats the connect packet or gives up
   * @param context pipeline slot to reply from
   * @param now current time in ms
   */
  public tick(context: HandlerContext, now: number): void {
    const server = this.server
    if (server?.state !== 'connecting') return
    if (now - this.connectStartedAt > this.settings.timeout) {
      this.fail(server, new Error('Connection timed out'))
      return
    }

    if (now - this.lastConnectAt >= ClientHandshake.connectInterval) {
      this.sendConnect(context, server, now)
    }
  }

  /**
   * Sorts the server's handshake packets by kind
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param sender where the server is
   * @param now current time in ms
   */
  public read(
    context: HandlerContext,
    bytes: Uint8Array,
    sender: PacketAddress,
    now: number,
  ): void {
    switch ((bytes[0] ?? 0) & 0x7f) {
      case PacketKind.challenge:
        this.challenge(context, bytes, now)
        return
      case PacketKind.accept:
        this.accept(context, bytes, now)
        return
      case PacketKind.refuse:
        this.refused(bytes)
        return
    }

    this.counters.malformed += 1
  }

  /**
   * Stops connecting over a socket error
   * @param error what the socket reported
   */
  public interrupt(error: unknown): void {
    const engine = this.server
    if (engine?.state !== 'connecting') return

    this.fail(engine, new Error('Connect was not sent', { cause: error }))
  }

  /**
   * Handles a server challenge packet on a client
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param now current time in ms
   */
  private challenge(
    context: HandlerContext,
    bytes: Uint8Array,
    now: number,
  ): void {
    const engine = this.server
    if (engine?.state !== 'connecting' || bytes.length < challengeSize) return
    if (!isOurs(bytes) || readUint32(bytes, 5) !== engine.salt) {
      return
    }

    this.cookieTime = readUint32(bytes, 9)
    this.cookie = RuntimeBytesHelper.copyOf(bytes, 13, 13 + cookieSize)
    this.sendConnect(context, engine, now)
  }

  /**
   * Handles a server accept packet on a client
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param now current time in ms
   */
  private accept(
    context: HandlerContext,
    bytes: Uint8Array,
    now: number,
  ): void {
    const old = this.server
    const encryption = this.settings.encryption
    const size = acceptSize + (encryption === null ? 0 : keySize)
    if (old?.state !== 'connecting') return
    if (bytes.length < size || !isOurs(bytes)) {
      this.counters.malformed += 1
      return
    }

    const theirs = Terms.read(bytes, acceptTerms)
    if (readUint32(bytes, 5) !== old.salt || theirs.refusal() !== null) {
      this.counters.malformed += 1
      return
    }

    const session = readUint32(bytes, 9)
    let cipher: PacketCipher | null = null
    if (encryption !== null) {
      const key = bytes.subarray(acceptSize, acceptSize + keySize)
      const pinned = encryption.serverPublicKey
      if (pinned !== null && !Buffer.from(pinned).equals(key)) {
        this.fail(old, new Error('Server key does not match'))
        return
      }

      try {
        cipher = encryption.exchange.derive(
          key,
          keySalt(old.salt, session),
          true,
        )
      } catch (cause) {
        this.fail(old, new Error('Server key does not match', { cause }))
        return
      }
    }

    const engine = this.factory.create(
      old.address,
      session,
      old.salt,
      this.terms.meet(theirs),
      cipher,
    )
    this.lifecycle.forget(old)
    this.lifecycle.open(engine, now)
    this.server = engine
    this.connecting.resolve(engine.peer)
    this.scheduler.schedule(engine)
    this.lifecycle.announce(context, engine)
  }

  /**
   * Handles a server refusal packet on a client
   * @param bytes the packet
   */
  private refused(bytes: Uint8Array): void {
    const engine = this.server
    if (engine?.state !== 'connecting') return
    if (bytes.length < refuseSize || !isOurs(bytes)) {
      this.counters.malformed += 1
      return
    }

    if (readUint32(bytes, 5) !== engine.salt) return

    this.fail(engine, new Error(refusalMessage(bytes[9] ?? 0)))
  }

  /**
   * Gives up on connecting, with the reason
   * @param engine the client's peer for the server
   * @param error why it can't connect
   */
  private fail(engine: PeerEngine, error: Error): void {
    this.lifecycle.forget(engine)
    this.connecting.reject(error)
  }

  /**
   * Sends the padded connect packet
   * @param context pipeline slot to reply from
   * @param engine the client's peer for the server
   * @param now current time in ms
   */
  private sendConnect(
    context: HandlerContext,
    engine: PeerEngine,
    now: number,
  ): void {
    const publicKey = this.settings.encryption?.exchange.publicKey ?? null

    this.lastConnectAt = now
    this.transport.emit(
      context,
      connectPacket(
        engine.salt,
        this.cookieTime,
        this.cookie,
        publicKey,
        this.terms,
      ),
      engine.address,
    )
    context.flush()
  }
}
