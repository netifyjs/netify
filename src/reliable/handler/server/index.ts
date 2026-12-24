import type { HandlerContext } from '../../../channel/context/index.ts'
import type { PacketAddress } from '../../../udp/packet/index.ts'
import type { PacketCipher } from '../../cipher/index.ts'
import { CookieJar } from '../../cookie/index.ts'
import {
  acceptPacket,
  isOurs,
  keySalt,
  readUint32,
  refusePacket,
} from '../../handshake/index.ts'
import {
  ConnectField,
  PacketKind,
  RefuseReason,
  connectSize,
  cookieSize,
  encryptFlag,
  keySize,
  protocolVersion,
} from '../../packet/index.ts'
import type { PeerEngine, ReliablePeer } from '../../peer/index.ts'
import type { PeerRegistry } from '../../registry/index.ts'
import { Terms } from '../../terms/index.ts'
import type { HandlerCounters } from '../counters/index.ts'
import { PeerFactory } from '../factory/index.ts'
import type { Handshake } from '../handshake/index.ts'
import type { PeerLifecycle } from '../lifecycle/index.ts'
import type { HandlerSettings } from '../settings/index.ts'
import type { PacketTransport } from '../transport/index.ts'

/**
 * Server-side stateless cookie challenges and admission
 * @class
 */
export class ServerHandshake implements Handshake {
  /**
   * Milliseconds before a new salt from a peer's address can replace it
   */
  public static readonly resaltAfter: number = 1000

  /**
   * Cookies a host may spend per stretch for each peer it's allowed
   */
  private static readonly spendsPerPeer: number = 32

  /**
   * Always null, any client may talk
   */
  public readonly server: null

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
   * Brings peers in and lets them go
   */
  private readonly lifecycle: PeerLifecycle

  /**
   * Factory for admitted peers
   */
  private readonly factory: PeerFactory

  /**
   * Hands out and checks connect cookies
   */
  private readonly cookies: CookieJar

  /**
   * Remaining outbound challenge tokens
   */
  private challengeTokens: number

  /**
   * Last timestamp the challenge token bucket refilled
   */
  private challengeRefilledAt: number

  /**
   * Fresh server admission gate
   * @param settings resolved handler settings
   * @param terms local handshake limits
   * @param registry active peer registry
   * @param transport outbound packet writer
   * @param counters shared drop and refusal counters
   * @param lifecycle brings peers in and lets them go
   * @param factory peer builder
   */
  public constructor(
    settings: HandlerSettings,
    terms: Terms,
    registry: PeerRegistry,
    transport: PacketTransport,
    counters: HandlerCounters,
    lifecycle: PeerLifecycle,
    factory: PeerFactory,
  ) {
    this.settings = settings
    this.terms = terms
    this.registry = registry
    this.transport = transport
    this.counters = counters
    this.lifecycle = lifecycle
    this.server = null
    this.factory = factory
    this.cookies = new CookieJar(
      Math.min(
        CookieJar.capacity,
        settings.maxPeersPerAddress * ServerHandshake.spendsPerPeer,
      ),
    )
    this.challengeTokens = settings.maxChallengesPerSecond
    this.challengeRefilledAt = performance.now()
  }

  /**
   * Rejects, there is no server to connect to
   */
  public get connected(): Promise<ReliablePeer> {
    return Promise.reject(new Error('Handler is a server'))
  }

  /**
   * Nothing to send, clients speak first
   */
  public start(): void {
    return
  }

  /**
   * Nothing to repeat, clients do that
   */
  public tick(): void {
    return
  }

  /**
   * Nothing to give up on
   */
  public interrupt(): void {
    return
  }

  /**
   * Nothing to give up on
   */
  public stop(): void {
    return
  }

  /**
   * Handles a client's connect packet
   * @param context pipeline slot to reply from
   * @param bytes the packet
   * @param sender who sent it
   * @param now current time in ms
   */
  public read(
    context: HandlerContext,
    bytes: Uint8Array,
    sender: PacketAddress,
    now: number,
  ): void {
    if (
      ((bytes[0] ?? 0) & 0x7f) !== PacketKind.connect ||
      !isOurs(bytes) ||
      bytes.length < connectSize
    ) {
      this.counters.malformed += 1
      return
    }

    if (bytes[ConnectField.version] !== protocolVersion) {
      const salt = readUint32(bytes, ConnectField.salt)
      this.refuse(context, sender, salt, RefuseReason.version)
      return
    }

    const salt = readUint32(bytes, ConnectField.salt)
    const existing = this.registry.find(sender)
    if (existing?.salt === salt) {
      this.sendAccept(context, existing)
      return
    }

    if (
      existing === undefined &&
      this.settings.admit !== null &&
      !this.settings.admit(sender.hostname)
    ) {
      this.counters.handshakesRefused += 1
      return
    }

    if (
      existing !== undefined &&
      now - existing.createdAt < ServerHandshake.resaltAfter
    ) {
      this.counters.handshakesRefused += 1
      return
    }

    const time = readUint32(bytes, ConnectField.time)
    const cookie = bytes.subarray(
      ConnectField.cookie,
      ConnectField.cookie + cookieSize,
    )
    if (!this.cookies.verify(sender, salt, time, cookie)) {
      if (
        this.settings.maxChallengesPerSecond > 0 &&
        !this.allowChallenge(now)
      ) {
        this.counters.handshakesRefused += 1
        return
      }

      const issued = CookieJar.now()
      const packet = this.transport.challengeBytes(
        context,
        sender,
        salt,
        issued,
        this.cookies,
      )
      this.transport.emit(context, packet, sender)
      this.transport.markChallengePending()
      return
    }

    const theirs = Terms.read(bytes, ConnectField.terms)
    if (theirs.refusal() !== null) {
      this.counters.malformed += 1
      return
    }

    const reason = this.barred(bytes, sender, theirs, existing)
    if (reason !== 0) {
      this.cookies.spend(cookie, sender)
      this.refuse(context, sender, salt, reason)
      return
    }

    if (!this.cookies.spend(cookie, sender)) {
      this.refuse(context, sender, salt, RefuseReason.full)
      return
    }

    const session = PeerFactory.random()
    let cipher: PacketCipher | null
    try {
      cipher = this.cipherFor(bytes, salt, session)
    } catch {
      this.refuse(context, sender, salt, RefuseReason.key)
      return
    }

    const engine = this.factory.create(
      sender,
      session,
      salt,
      this.terms.meet(theirs),
      cipher,
    )
    this.admit(context, engine, existing, now)
  }

  /**
   * Consumes one token from the outbound challenge rate limiter
   * @param now current time in ms
   */
  private allowChallenge(now: number): boolean {
    const rate = this.settings.maxChallengesPerSecond
    const elapsed = now - this.challengeRefilledAt
    if (elapsed > 0) {
      this.challengeTokens = Math.min(
        rate,
        this.challengeTokens + (rate * elapsed) / 1000,
      )
      this.challengeRefilledAt = now
    }

    if (this.challengeTokens < 1) return false

    this.challengeTokens -= 1
    return true
  }

  /**
   * Why a client that proved its address can't come in, or 0
   * @param bytes its connect packet
   * @param sender where it is
   * @param theirs the client's limits
   * @param existing the old peer at that address, or undefined
   */
  private barred(
    bytes: Uint8Array,
    sender: PacketAddress,
    theirs: Terms,
    existing: PeerEngine | undefined,
  ): number {
    const settings = this.settings
    const encrypted = ((bytes[ConnectField.flags] ?? 0) & encryptFlag) !== 0
    if (!this.terms.matches(theirs)) return RefuseReason.lanes
    if (encrypted !== (settings.encryption !== null)) {
      return RefuseReason.encryption
    }

    if (existing !== undefined) return 0
    if (this.registry.size >= settings.maxPeers) return RefuseReason.full

    const crowded = this.registry.near(sender) >= settings.maxPeersPerAddress
    return crowded ? RefuseReason.full : 0
  }

  /**
   * Cipher for a new session, or null without encryption
   * @param bytes the client's connect packet
   * @param salt the client's handshake number
   * @param session the new session id
   */
  private cipherFor(
    bytes: Uint8Array,
    salt: number,
    session: number,
  ): PacketCipher | null {
    const encryption = this.settings.encryption
    if (encryption === null) return null

    const key = bytes.subarray(ConnectField.key, ConnectField.key + keySize)
    return encryption.exchange.derive(key, keySalt(salt, session), false)
  }

  /**
   * Refuses a client
   * @param context pipeline slot to reply from
   * @param sender who to tell
   * @param salt the client's handshake number
   * @param reason one of RefuseReason
   */
  private refuse(
    context: HandlerContext,
    sender: PacketAddress,
    salt: number,
    reason: number,
  ): void {
    this.counters.handshakesRefused += 1
    this.transport.emit(context, refusePacket(salt, reason), sender)
    context.flush()
  }

  /**
   * Lets a checked client in, replacing an old session from the same address
   * @param context pipeline slot to reply from
   * @param engine the new peer
   * @param existing the old peer at that address, or undefined
   * @param now current time in ms
   */
  private admit(
    context: HandlerContext,
    engine: PeerEngine,
    existing: PeerEngine | undefined,
    now: number,
  ): void {
    if (existing !== undefined) this.lifecycle.drop(context, existing, 'closed')
    this.lifecycle.open(engine, now)
    this.sendAccept(context, engine)
    this.lifecycle.announce(context, engine)
  }

  /**
   * Sends the server's accept packet
   * @param context pipeline slot to reply from
   * @param engine the new peer
   */
  private sendAccept(context: HandlerContext, engine: PeerEngine): void {
    const publicKey = this.settings.encryption?.exchange.publicKey ?? null

    this.transport.emit(
      context,
      acceptPacket(engine.salt, engine.session, publicKey, this.terms),
      engine.address,
    )
    context.flush()
  }
}
