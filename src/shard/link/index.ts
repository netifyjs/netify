import {
  chmodSync,
  linkSync,
  lstatSync,
  mkdirSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
} from 'node:fs'
import { isIPv4 } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { deserialize, serialize } from 'bun:jsc'

import { Admission } from '../../bootstrap/admission/index.ts'
import { Bootstrap } from '../../bootstrap/client/index.ts'
import { ServerBootstrap } from '../../bootstrap/server/index.ts'
import { ByteBuf } from '../../buffer/index.ts'
import type { Channel } from '../../channel/index.ts'
import type { HandlerContext } from '../../channel/context/index.ts'
import type { Outcome } from '../../channel/handler/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import type { Pipeline } from '../../channel/pipeline/index.ts'
import type { ServerChannel } from '../../bootstrap/listener/index.ts'
import { Cluster } from '../../cluster/index.ts'
import { LengthFieldBasedFrameDecoder } from '../../codec/length/index.ts'
import { LengthFieldPrepender } from '../../codec/prepender/index.ts'
import { ConsoleLogger, type Logger } from '../../logger/index.ts'
import type { ShardMessage } from '../envelope/index.ts'
import { LinkCipher } from '../cipher/index.ts'
import {
  LinkHandshake,
  type LinkChallenge,
  type LinkHello,
} from '../handshake/index.ts'
import type { Discovery, ShardMember, ShardPeer } from '../member/index.ts'
import { ShardStoppedError } from './error/index.ts'

/**
 * Native UTF-8 slice method on Bun's Buffer prototype
 */
const utf8Slice = (
  Buffer.prototype as unknown as {
    readonly utf8Slice: (this: Uint8Array, start: number, end: number) => string
  }
).utf8Slice

/**
 * Cached UTF-8 topic bytes and decoded name
 */
type HeardTopic = {
  /**
   * Raw UTF-8 bytes of the topic
   */
  readonly bytes: Uint8Array

  /**
   * Decoded topic name
   */
  readonly name: string
}

/**
 * Called with a message from another shard
 */
export type ShardListener = (data: unknown, from: number) => void

/**
 * Answers a request from another shard
 */
export type ShardResponder = (data: unknown, from: number) => unknown

/**
 * A newer link's socket file and the spare name that keeps it
 */
type KeptSocket = {
  /**
   * Where shards dial
   */
  readonly path: string

  /**
   * A second name for the same socket
   */
  readonly spare: string
}

/**
 * Hears bytes relayed from another shard
 * @param topic what they were relayed on
 * @param bytes the payload
 * @param from the shard that sent them
 */
export type ShardRelay = (
  topic: string,
  bytes: Uint8Array,
  from: number,
) => void

/**
 * Hears bytes another shard sent on one topic
 * @param bytes the payload
 * @param from the shard that sent them
 */
export type ShardBytesListener = (bytes: Uint8Array, from: number) => void

/**
 * Who hears the bytes of one topic
 */
type BytesRoute = {
  /**
   * The topic as it's written in a record
   */
  readonly name: Uint8Array

  /**
   * Gets each payload
   */
  readonly listener: ShardBytesListener
}

/**
 * Hears about a connection to another shard going away
 * @param shard the one that dropped
 */
export type ShardWatcher = (shard: number) => void

/**
 * Hears about a shard joining or leaving the cluster
 * @param shard the one that came or went
 */
export type ShardMembership = (shard: number) => void

/**
 * Hears that this shard lost its place in the cluster
 */
export type ShardFence = () => void

/**
 * What a finished handshake settled
 */
type Agreement = {
  /**
   * Link protocol both sides speak
   */
  readonly version: number

  /**
   * Seals frames, or null
   */
  readonly cipher: LinkCipher | null
}

/**
 * Settings for ShardLink
 */
export type ShardLinkOptions = {
  /**
   * This shard, the cluster worker id by default
   */
  readonly id?: number

  /**
   * Every shard's address by id, Unix sockets for the local cluster by default
   */
  readonly peers?: readonly ShardPeer[]

  /**
   * Finds shards as they come and go, in place of peers
   */
  readonly discovery?: Discovery

  /**
   * Where other shards reach this one, needed with discovery
   */
  readonly address?: ShardPeer

  /**
   * Where this shard listens, the address by default
   */
  readonly bind?: ShardPeer

  /**
   * Milliseconds between discovery checks, 1000 by default
   */
  readonly refresh?: number

  /**
   * How long a request waits for its reply in milliseconds, 5000 by default
   */
  readonly timeout?: number

  /**
   * How long a handed off player waits to be claimed in milliseconds, 30000 by default
   */
  readonly handoffTimeout?: number

  /**
   * Biggest message in bytes, 16 MiB by default
   */
  readonly maxMessageSize?: number

  /**
   * Unsent bytes a shard may have waiting, 16 MiB by default
   */
  readonly maxBacklog?: number

  /**
   * Secret other shards must prove
   */
  readonly secret?: string | Uint8Array

  /**
   * Allows remote links without a secret
   */
  readonly insecure?: boolean

  /**
   * Where listener failures go, the console by default
   */
  readonly logger?: Logger
}

/**
 * Counts since the link opened
 */
export type ShardLinkStats = {
  /**
   * Messages sent to other shards
   */
  readonly sent: number

  /**
   * Messages that came in from other shards
   */
  readonly received: number

  /**
   * Requests made
   */
  readonly requests: number

  /**
   * Requests that failed or timed out
   */
  readonly failures: number

  /**
   * Connections made to other shards
   */
  readonly connects: number

  /**
   * Connections to other shards that were lost
   */
  readonly drops: number

  /**
   * Sends dropped for a slow or unreachable shard
   */
  readonly shed: number

  /**
   * Incoming connections turned away
   */
  readonly refused: number

  /**
   * Players handed off
   */
  readonly handoffs: number

  /**
   * Handed off players who arrived
   */
  readonly claimed: number

  /**
   * Handed off players taken back
   */
  readonly recalled: number

  /**
   * Handed off players nobody claimed in time
   */
  readonly expired: number

  /**
   * Handed off players still here
   */
  readonly departing: number
}

/**
 * Running totals behind the stats
 */
type Tally = Record<Exclude<keyof ShardLinkStats, 'departing'>, number>

/**
 * A request waiting for its reply
 */
type Waiting = {
  /**
   * Settles the request
   */
  readonly resolvers: PromiseWithResolvers<unknown>

  /**
   * Shard it went to
   */
  readonly shard: number

  /**
   * When it times out, in milliseconds
   */
  readonly at: number
}

/**
 * A handed off player nobody has claimed yet
 */
type Departure = {
  /**
   * Their state as it was at the handoff
   */
  readonly bytes: Uint8Array

  /**
   * The only shard allowed to take them
   */
  readonly shard: number

  /**
   * The process that took them, or null
   */
  taker: string | null

  /**
   * Drops them if nobody claims in time
   */
  readonly timer: Timer
}

/**
 * What a new shard sends to take a player
 */
type Claim = {
  /**
   * From handoff
   */
  readonly token: string

  /**
   * The process asking
   */
  readonly instance: string
}

/**
 * A connection to another shard, or one being made
 */
type Peer = {
  /**
   * The channel, or null
   */
  channel: Channel | null

  /**
   * The channel while it's still shaking hands, or null
   */
  dialling: Channel | null

  /**
   * Cancels an in-flight dial, or null
   */
  dialAbort: AbortController | null

  /**
   * Messages waiting to go out together
   */
  queue: ShardMessage[]

  /**
   * Relayed records waiting to go out together, or null
   */
  relayed: ByteBuf | null

  /**
   * Recently sent relay buffer waiting for pending bytes to clear, or null
   */
  spareRelayed: ByteBuf | null

  /**
   * Target capacity for the next relay buffer
   */
  relayCapacity: number

  /**
   * Finished frames waiting for the connection
   */
  parked: Frame[]

  /**
   * Bytes across the parked frames
   */
  parkedBytes: number

  /**
   * Seals frames to this shard, or null
   */
  cipher: LinkCipher | null

  /**
   * Link protocol agreed with this shard, 0 before the handshake
   */
  version: number

  /**
   * Gives up on a slow dial, or null
   */
  timer: Timer | null
}

/**
 * Messages for a shard discovery hasn't listed yet
 */
type Stranger = {
  /**
   * What's waiting
   */
  readonly messages: ShardMessage[]

  /**
   * Gives up on them
   */
  readonly timer: Timer
}

/**
 * One frame's contents before the length goes on
 */
type Frame = {
  /**
   * Messages or relayed records
   */
  readonly kind: number

  /**
   * What the frame carries
   */
  readonly body: Uint8Array
}

/**
 * How a shard that keeps failing is held off
 */
type Retry = {
  /**
   * Failed tries in a row
   */
  readonly failures: number

  /**
   * No dialling before this time, in milliseconds
   */
  readonly until: number
}

/**
 * Keeps connections that haven't proved themselves few and their frames small
 * @class
 */
class LinkGate {
  /**
   * Largest frame before a connection is trusted
   */
  public static readonly handshakeFrame: number = 256

  /**
   * Untrusted connections allowed from one remote host at once
   */
  public static readonly perAddressLimit: number = 64

  /**
   * Largest frame once it is
   */
  private readonly frameLimit: number

  /**
   * Untrusted connections allowed at once
   */
  private readonly limit: number

  /**
   * Untrusted connections allowed from one remote host at once
   */
  private readonly perAddressMax: number

  /**
   * Untrusted connections open now by peer group
   */
  private readonly perAddress: Map<string, number>

  /**
   * Untrusted connections open now
   */
  private strangers: number

  /**
   * @param frameLimit largest frame a trusted connection sends
   * @param limit untrusted connections allowed at once
   * @param perAddressMax untrusted connections allowed from one host
   */
  public constructor(
    frameLimit: number,
    limit: number,
    perAddressMax: number = LinkGate.perAddressLimit,
  ) {
    this.frameLimit = frameLimit
    this.limit = limit
    this.perAddressMax = perAddressMax
    this.perAddress = new Map<string, number>()
    this.strangers = 0
  }

  /**
   * Length framing that takes frames up to a size
   * @param maxFrameLength largest frame let through
   */
  public static frames(maxFrameLength: number): LengthFieldBasedFrameDecoder {
    return new LengthFieldBasedFrameDecoder({
      /**
       * Anything longer closes the connection
       */
      maxFrameLength,
      /**
       * Four byte length in front of each frame
       */
      lengthFieldLength: 4,
      /**
       * Handlers get the frame without its length
       */
      initialBytesToStrip: 4,
    })
  }

  /**
   * Counts a new untrusted connection, false if overall or per host limits are full
   * @param address the peer's IP, or empty for Unix sockets
   */
  public enter(address: string): boolean {
    if (this.strangers >= this.limit) return false
    if (address !== '') {
      const group = Admission.groupOf(address)
      const count = this.perAddress.get(group) ?? 0
      if (count >= this.perAddressMax) return false

      this.perAddress.set(group, count + 1)
    }

    this.strangers += 1
    return true
  }

  /**
   * Stops counting an untrusted connection
   * @param address the peer's IP, same as enter saw
   */
  public leave(address: string): void {
    this.strangers -= 1
    if (address === '') return

    const group = Admission.groupOf(address)
    const left = (this.perAddress.get(group) ?? 1) - 1
    if (left <= 0) this.perAddress.delete(group)
    else this.perAddress.set(group, left)
  }

  /**
   * Lets full sized frames through on a trusted connection
   * @param pipeline the connection's handlers
   */
  public widen(pipeline: Pipeline): void {
    pipeline.replace('frames', 'frames', LinkGate.frames(this.frameLimit))
  }
}

/**
 * Passes frames from other shards to the link
 * @class
 */
class ShardReceiver extends InboundHandlerAdapter<ByteBuf> {
  /**
   * The link
   */
  private readonly link: ShardLink

  /**
   * Checks diallers' secrets, or null
   */
  private readonly handshake: LinkHandshake | null

  /**
   * Milliseconds the dialler gets to prove itself
   */
  private readonly timeout: number

  /**
   * Whether frames get sealed
   */
  private readonly sealed: boolean

  /**
   * Called on a refused connection
   */
  private readonly refused: () => void

  /**
   * Caps untrusted connections and widens frames on trust
   */
  private readonly gate: LinkGate

  /**
   * Opens the dialler's frames, or null
   */
  private cipher: LinkCipher | null

  /**
   * Dialler's hello, or null
   */
  private hello: LinkHello | null

  /**
   * Nonce this side answered with, or null
   */
  private answered: Uint8Array | null

  /**
   * Whether the dialler is trusted
   */
  private trusted: boolean

  /**
   * Handshake deadline, or null
   */
  private timer: Timer | null

  /**
   * Whether the gate counts this connection
   */
  private counted: boolean

  /**
   * Remote address recorded on activation
   */
  private remote: string

  /**
   * Whether the dialler has been refused and closed
   */
  private closed: boolean

  /**
   * Guards one incoming connection
   * @param link where messages go
   * @param handshake checks the secret, or null
   * @param timeout milliseconds the dialler gets
   * @param sealed whether to seal frames
   * @param refused called on refusal
   * @param gate caps untrusted connections
   */
  public constructor(
    link: ShardLink,
    handshake: LinkHandshake | null,
    timeout: number,
    sealed: boolean,
    refused: () => void,
    gate: LinkGate,
  ) {
    super()

    this.link = link
    this.handshake = handshake
    this.timeout = timeout
    this.sealed = sealed
    this.refused = refused
    this.gate = gate
    this.cipher = null
    this.hello = null
    this.answered = null
    this.trusted = false
    this.timer = null
    this.counted = false
    this.remote = ''
    this.closed = false
  }

  /**
   * Starts the handshake clock, or turns the dialler away if too many are waiting
   * @param context the new connection
   */
  public override channelActive(context: HandlerContext): Outcome {
    this.remote = context.channel.remoteAddress
    if (!this.gate.enter(this.remote)) {
      this.refuse(context, 'Link was refused')
      return
    }

    this.counted = true
    this.timer = setTimeout((): void => {
      this.refuse(context, 'Link was refused')
    }, this.timeout)
    this.timer.unref()

    context.fireChannelActive()
  }

  /**
   * Stops the clock
   * @param context the closed connection
   */
  public override channelInactive(context: HandlerContext): Outcome {
    this.settle()
    context.fireChannelInactive()
  }

  /**
   * Passes on messages from a trusted dialler
   * @param context the connection
   * @param frame incoming bytes
   */
  public override channelRead(context: HandlerContext, frame: ByteBuf): void {
    if (this.closed) return

    const bytes = frame.toUint8Array()
    if (!this.trusted) {
      this.greet(context, bytes)
      return
    }

    const opened = this.cipher === null ? bytes : this.cipher.open(bytes)
    const kind = opened?.[0]
    if (opened === null || kind === undefined) {
      this.refuse(context, 'Link was refused')
      return
    }

    this.link.accept(kind, opened.subarray(1))
  }

  /**
   * Reads the next handshake frame
   * @param context the connection
   * @param bytes the frame
   */
  private greet(context: HandlerContext, bytes: Uint8Array): void {
    const handshake = this.handshake

    if (this.hello === null || this.answered === null) {
      const hello = LinkHandshake.readHello(bytes)
      if (hello === null) {
        this.refuse(context, 'Link version does not match')
        return
      }

      if (handshake === null) {
        context.writeAndFlush(LinkHandshake.welcome(hello.version))
        this.trust(context)
        return
      }

      this.hello = hello
      this.answered = LinkHandshake.nonce()
      context.writeAndFlush(handshake.challenge(hello, this.answered))
      return
    }

    if (handshake?.accepts(bytes, this.hello, this.answered) !== true) {
      this.refuse(context, 'Secret does not match')
      return
    }

    if (this.sealed) {
      const hello = this.hello
      this.cipher = handshake.cipher(
        hello.version,
        hello.dialled,
        this.answered,
      )
    }

    this.trust(context)
  }

  /**
   * Takes the dialler in and lets its full sized frames through
   * @param context the connection
   */
  private trust(context: HandlerContext): void {
    this.trusted = true
    this.settle()
    this.gate.widen(context.pipeline)
  }

  /**
   * Tells a dialler why it's turned away and hangs up
   * @param context the connection
   * @param reason what the dialler is told
   */
  private refuse(context: HandlerContext, reason: string): void {
    if (this.closed) return

    this.closed = true
    this.settle()
    this.refused()
    context.writeAndFlush(LinkHandshake.refusal(reason))
    void context.close()
  }

  /**
   * Clears the handshake clock and stops counting the connection
   */
  private settle(): void {
    if (this.counted) this.gate.leave(this.remote)
    this.counted = false
    if (this.timer === null) return

    clearTimeout(this.timer)
    this.timer = null
  }
}

/**
 * Dialler side of the shard handshake
 * @class
 */
class ShardDialler extends InboundHandlerAdapter<ByteBuf> {
  /**
   * Signs and checks proofs, or null
   */
  private readonly handshake: LinkHandshake | null

  /**
   * Whether frames are sealed after the handshake
   */
  private readonly sealed: boolean

  /**
   * Called with the version and cipher once the other shard is trusted
   */
  private readonly ready: (agreement: Agreement) => void

  /**
   * Called with the reason if the other shard can't be used
   */
  private readonly failed: (reason: string) => void

  /**
   * Our nonce
   */
  private readonly dialled: Uint8Array

  /**
   * Set once the other shard has proved itself
   */
  private trusted: boolean

  /**
   * Picks a nonce
   * @param handshake signs and checks proofs, or null
   * @param sealed whether frames are sealed after the handshake
   * @param ready called with the version and cipher once the other shard is trusted
   * @param failed called with the reason if it can't be used
   */
  public constructor(
    handshake: LinkHandshake | null,
    sealed: boolean,
    ready: (agreement: Agreement) => void,
    failed: (reason: string) => void,
  ) {
    super()

    this.handshake = handshake
    this.sealed = sealed
    this.ready = ready
    this.failed = failed
    this.dialled = LinkHandshake.nonce()
    this.trusted = false
  }

  /**
   * The frame that opens the handshake
   */
  public get hello(): Uint8Array {
    return LinkHandshake.hello(this.dialled)
  }

  /**
   * Checks the listener's answer and sends this side's proof
   * @param context the connection
   * @param frame the listener's answer
   */
  public override channelRead(context: HandlerContext, frame: ByteBuf): void {
    const bytes = frame.toUint8Array()
    const refusal = LinkHandshake.readRefusal(bytes)
    if (refusal !== null) {
      this.failed(refusal)
      return
    }

    if (this.trusted) return

    const agreement = this.answer(context, bytes)
    if (agreement === null) {
      this.failed('Secret does not match')
      return
    }

    this.trusted = true
    this.ready(agreement)
  }

  /**
   * Proves this shard if asked, giving what was agreed or null
   * @param context the connection
   * @param bytes the listener's answer
   */
  private answer(context: HandlerContext, bytes: Uint8Array): Agreement | null {
    const handshake = this.handshake
    const welcomed = LinkHandshake.readWelcome(bytes)
    if (handshake === null) {
      return welcomed === null ? null : { version: welcomed, cipher: null }
    }

    if (welcomed !== null) return null

    const challenge = handshake.readChallenge(bytes, this.dialled)
    if (challenge === null) return null

    context.writeAndFlush(handshake.proof(this.dialled, challenge))
    return {
      version: challenge.version,
      cipher: this.sealed ? this.cipherFor(handshake, challenge) : null,
    }
  }

  /**
   * Frame cipher for a checked challenge
   * @param handshake signs the key
   * @param challenge the listener's nonce and version
   */
  private cipherFor(
    handshake: LinkHandshake,
    challenge: LinkChallenge,
  ): LinkCipher {
    return handshake.cipher(challenge.version, this.dialled, challenge.answered)
  }
}

/**
 * Sends messages, requests and players between shards over direct connections
 * @class
 */
export class ShardLink {
  /**
   * Topic a new shard takes a handed off player on
   */
  public static readonly claimTopic: string = 'netify:claim'

  /**
   * Topic a new shard confirms a player's arrival on
   */
  public static readonly settledTopic: string = 'netify:settled'

  /**
   * Topic a shard names its process on
   */
  public static readonly instanceTopic: string = 'netify:instance'

  /**
   * Ids run from 0 up to this
   */
  public static readonly maxShards: number = 1024

  /**
   * Marks a failed dial with nothing listening at the shard's address
   */
  private static readonly stopped: string = 'Shard is not running'

  /**
   * Milliseconds between tries at a shard that's restarting
   */
  private static readonly retryDelay: number = 50

  /**
   * Marks a frame of messages
   */
  private static readonly messageKind: number = 0

  /**
   * Marks a frame of relayed records
   */
  private static readonly relayKind: number = 1

  /**
   * Goes in front of sealed messages
   */
  private static readonly messageLead: Uint8Array = Uint8Array.of(0)

  /**
   * Goes in front of sealed relayed records
   */
  private static readonly relayLead: Uint8Array = Uint8Array.of(1)

  /**
   * Most messages in one frame
   */
  private static readonly batchLimit: number = 1024

  /**
   * Bytes of relayed records one frame is filled to
   */
  private static readonly relayLimit: number = 256 * 1024

  /**
   * Starting size of a relay buffer
   */
  private static readonly relayStart: number = 4096

  /**
   * Most record heads kept for raw bytes topics
   */
  private static readonly headLimit: number = 256

  /**
   * Frames up to this size are copied next to their length
   */
  private static readonly stagedBelow: number = 4092

  /**
   * Messages kept for a shard that hasn't answered the dial yet
   */
  private static readonly dialLimit: number = 4096

  /**
   * Wait after the first failed dial, in milliseconds
   */
  private static readonly firstRetryDelay: number = 25

  /**
   * Longest wait between dials, in milliseconds
   */
  private static readonly maxRetryDelay: number = 500

  /**
   * Turns topics into bytes
   */
  private static readonly encoder: TextEncoder = new TextEncoder()

  /**
   * Bytes kept free for the envelope around a handed off player
   */
  private static readonly envelopeSize: number = 512

  /**
   * This shard
   */
  public readonly id: number

  /**
   * Every shard's address by id, this one included
   */
  private readonly peers: Map<number, ShardPeer>

  /**
   * Ids of every shard in order, this one included
   */
  private roster: readonly number[]

  /**
   * Where this shard listens, or null for a lone shard
   */
  private readonly own: ShardPeer | null

  /**
   * Owner-only directory holding default local cluster sockets, or null
   */
  private readonly localDirectory: string | null

  /**
   * Finds shards as they come and go, or null for a fixed list
   */
  private readonly discovery: Discovery | null

  /**
   * Milliseconds between discovery checks
   */
  private readonly refreshEvery: number

  /**
   * Runs discovery checks, or null
   */
  private poller: Timer | null

  /**
   * Whether a discovery check is running
   */
  private reading: boolean

  /**
   * Whether discovery has listed this shard yet
   */
  private confirmed: boolean

  /**
   * Set once this shard lost its place
   */
  private fenced: boolean

  /**
   * Told about each shard that joins
   */
  private readonly joiners: Set<ShardMembership>

  /**
   * Messages for shards discovery hasn't listed yet
   */
  private readonly strangers: Map<number, Stranger>

  /**
   * Told about each shard that leaves
   */
  private readonly leavers: Set<ShardMembership>

  /**
   * Told if this shard loses its place
   */
  private readonly fences: Set<ShardFence>

  /**
   * Request timeout in milliseconds
   */
  private readonly timeout: number

  /**
   * Handoff timeout in milliseconds
   */
  private readonly handoffTimeout: number

  /**
   * Biggest message in bytes
   */
  private readonly maxMessageSize: number

  /**
   * Listeners by topic
   */
  private readonly listeners: Map<string, ShardListener>

  /**
   * Responders by topic
   */
  private readonly responders: Map<string, ShardResponder>

  /**
   * Requests waiting for replies by id
   */
  private readonly waiting: Map<number, Waiting>

  /**
   * Players sent away and not claimed yet, by token
   */
  private readonly departures: Map<string, Departure>

  /**
   * Outgoing connections by shard
   */
  private readonly connections: Map<number, Peer>

  /**
   * Connections with messages waiting to go out
   */
  private dirty: Set<Peer>

  /**
   * Spare set swapped with dirty during flushes
   */
  private flushing: Set<Peer>

  /**
   * Earliest next dial for each shard that failed lately
   */
  private readonly retries: Map<number, Retry>

  /**
   * Told about each lost connection
   */
  private readonly watchers: Set<ShardWatcher>

  /**
   * Unsent bytes a shard may have waiting
   */
  private readonly maxBacklog: number

  /**
   * Who hears raw bytes, by topic
   */
  private readonly routes: Map<string, BytesRoute>

  /**
   * Flat snapshot of raw bytes routes for indexed lookup
   */
  private routeList: BytesRoute[]

  /**
   * Record heads of the topics raw bytes were sent on
   */
  private readonly heads: Map<string, Uint8Array>

  /**
   * Hears relayed records, or null
   */
  private relayer: ShardRelay | null

  /**
   * Topic the relay head was built for
   */
  private relayTopic: string

  /**
   * Encoded topic with room for the payload size
   */
  private relayHead: Uint8Array

  /**
   * Bytes of the last topic that came in
   */
  private heardBytes: Uint8Array

  /**
   * The last topic that came in
   */
  private heardTopic: string

  /**
   * Bounded hash-to-string cache of recently received relay topics
   */
  private readonly heardCache: Map<number, HeardTopic>

  /**
   * Fails requests that waited too long, or null
   */
  private sweeper: Timer | null

  /**
   * Bound flush for the microtask
   */
  private readonly flusher: () => void

  /**
   * Where other shards connect, null for a lone shard
   */
  private server: ServerChannel | null

  /**
   * Identity of the Unix socket file this link bound, or null
   */
  private socket: string | null

  /**
   * Names this process, new on every start
   */
  private readonly instance: string

  /**
   * Checks shard secrets, or null
   */
  private readonly handshake: LinkHandshake | null

  /**
   * Caps connections still proving themselves
   */
  private readonly gate: LinkGate

  /**
   * Whether remote links may skip the secret
   */
  private readonly insecure: boolean

  /**
   * Running totals
   */
  private readonly tally: Tally

  /**
   * Hears about listeners that threw and batches that made no sense
   */
  private readonly logger: Logger

  /**
   * Last request id used
   */
  private nextId: number

  /**
   * Settles drain, or null
   */
  private idle: PromiseWithResolvers<undefined> | null

  /**
   * Set by close
   */
  private closed: boolean

  /**
   * Sets up a link, use open to start listening
   * @param options id, peers and timeouts
   * @param id this shard
   * @param instance names this process
   */
  private constructor(options: ShardLinkOptions, id: number, instance: string) {
    const discovery = options.discovery ?? null
    const listed = options.peers ?? ShardLink.localPeers()

    this.id = id
    this.discovery = discovery
    this.peers = new Map<number, ShardPeer>(
      discovery === null ? listed.entries() : [],
    )
    if (discovery !== null && options.address !== undefined) {
      this.peers.set(id, options.address)
    }

    this.roster = ShardLink.sorted(this.peers.keys(), id)
    this.own =
      discovery === null
        ? (this.peers.get(id) ?? null)
        : (options.bind ?? options.address ?? null)
    this.localDirectory =
      discovery === null &&
      options.peers === undefined &&
      Cluster.clusterId !== null
        ? ShardLink.localDirectoryFor(Cluster.clusterId)
        : null
    this.refreshEvery = options.refresh ?? 1000
    this.poller = null
    this.reading = false
    this.confirmed = false
    this.fenced = false
    this.joiners = new Set<ShardMembership>()
    this.strangers = new Map<number, Stranger>()
    this.leavers = new Set<ShardMembership>()
    this.fences = new Set<ShardFence>()
    this.timeout = options.timeout ?? 5000
    this.handoffTimeout = options.handoffTimeout ?? 30000
    this.maxMessageSize = options.maxMessageSize ?? 16 * 1024 * 1024
    this.listeners = new Map<string, ShardListener>()
    this.responders = new Map<string, ShardResponder>()
    this.waiting = new Map<number, Waiting>()
    this.departures = new Map<string, Departure>()
    this.connections = new Map<number, Peer>()
    this.dirty = new Set<Peer>()
    this.flushing = new Set<Peer>()
    this.retries = new Map<number, Retry>()
    this.watchers = new Set<ShardWatcher>()
    this.maxBacklog = options.maxBacklog ?? 16 * 1024 * 1024
    this.routes = new Map<string, BytesRoute>()
    this.routeList = []
    this.heads = new Map<string, Uint8Array>()
    this.relayer = null
    this.relayTopic = ''
    this.relayHead = new Uint8Array(0)
    this.heardBytes = new Uint8Array(0)
    this.heardTopic = ''
    this.heardCache = new Map<number, HeardTopic>()
    this.sweeper = null
    this.server = null
    this.socket = null
    this.instance = instance
    this.handshake = ShardLink.handshakeFor(options)
    this.gate = new LinkGate(
      this.maxMessageSize + 5 + LinkCipher.overhead,
      ShardLink.maxShards,
    )
    this.insecure = options.insecure ?? false
    this.logger = options.logger ?? new ConsoleLogger()
    this.tally = {
      sent: 0,
      received: 0,
      requests: 0,
      failures: 0,
      connects: 0,
      drops: 0,
      shed: 0,
      refused: 0,
      handoffs: 0,
      claimed: 0,
      recalled: 0,
      expired: 0,
    }
    this.nextId = 0
    this.idle = null
    this.closed = false
    this.flusher = (): void => {
      const peers = this.dirty
      if (peers.size === 0) return

      this.dirty = this.flushing
      this.flushing = peers
      for (const peer of peers) this.transmit(peer)
      peers.clear()
    }

    this.responders.set(
      ShardLink.claimTopic,
      (claim: unknown, from: number): Uint8Array | null =>
        this.take(claim as Claim, from),
    )
    this.responders.set(ShardLink.instanceTopic, (): string => this.instance)
    this.listeners.set(
      ShardLink.settledTopic,
      (token: unknown, from: number): void => {
        this.settled(String(token), from)
      },
    )
  }

  /**
   * Starts listening for other shards
   * @param options id, peers and timeouts
   */
  public static async open(options: ShardLinkOptions = {}): Promise<ShardLink> {
    const early = ShardLink.optionsRefusal(options)
    if (early !== null) throw new RangeError(early)

    const instance = crypto.randomUUID()
    const discovery = options.discovery ?? null
    const id =
      discovery === null
        ? (options.id ?? Cluster.workerId ?? 0)
        : await ShardLink.join(discovery, options, instance)

    const link = new ShardLink(options, id, instance)
    try {
      const reason = link.refusal()
      if (reason !== null) throw new RangeError(reason)

      await link.listen()
      await link.start()
    } catch (error) {
      await link.close()
      throw error
    }

    return link
  }

  /**
   * Checks options that matter before joining
   * @param options what the caller passed in
   */
  private static optionsRefusal(options: ShardLinkOptions): string | null {
    const refresh = options.refresh ?? 1000
    if (!Number.isInteger(refresh) || refresh < 10) return 'Refresh is invalid'
    if (options.discovery === undefined) return null
    if (options.peers !== undefined) return 'Peers and discovery are both set'
    if (options.address === undefined) return 'Address is missing'

    return null
  }

  /**
   * Takes a place in the cluster
   * @param discovery where the cluster is kept
   * @param options id and address
   * @param instance names this process
   */
  private static join(
    discovery: Discovery,
    options: ShardLinkOptions,
    instance: string,
  ): Promise<number> {
    return discovery.join({
      id: options.id ?? null,
      address: options.address ?? { unix: '' },
      instance,
      limit: ShardLink.maxShards,
    })
  }

  /**
   * Reads the cluster once and keeps checking it
   */
  private async start(): Promise<void> {
    if (this.discovery === null) return

    this.apply(await this.discovery.members())
    this.poller = setInterval((): void => {
      this.tick()
    }, this.refreshEvery)
    this.poller.unref()
  }

  /**
   * Ids in order with this one among them
   * @param ids every other id
   * @param self this shard
   */
  private static sorted(ids: Iterable<number>, self: number): number[] {
    const all = new Set<number>(ids)
    all.add(self)

    return [...all].sort((left: number, right: number): number => left - right)
  }

  /**
   * Owner-only directory path for one local cluster's sockets
   * @param cluster the cluster id
   */
  private static localDirectoryFor(cluster: string): string {
    return join(tmpdir(), `netify-${cluster}`)
  }

  /**
   * Unix socket paths for every worker in this cluster, empty outside one
   */
  private static localPeers(): ShardPeer[] {
    const cluster = Cluster.clusterId
    const count = Cluster.workerCount
    if (cluster === null || count === null) return []

    const directory = ShardLink.localDirectoryFor(cluster)
    return Array.from(
      { length: count },
      (_: unknown, index: number): ShardPeer => ({
        unix: join(directory, `${String(index)}.sock`),
      }),
    )
  }

  /**
   * Listens on a topic, replacing any listener before it
   * @param topic the topic
   * @param listener gets the data and the sending shard
   */
  public on(topic: string, listener: ShardListener): this {
    this.listeners.set(topic, listener)
    return this
  }

  /**
   * Names this process, new on every start
   */
  public get process(): string {
    return this.instance
  }

  /**
   * Ids of every shard in order, this one included
   */
  public get members(): readonly number[] {
    return this.roster
  }

  /**
   * How many shards there are right now, this one included
   */
  public get count(): number {
    return this.roster.length
  }

  /**
   * Whether a shard is part of the cluster
   * @param shard the id
   */
  public has(shard: number): boolean {
    return this.peers.has(shard) || shard === this.id
  }

  /**
   * Link protocol agreed with a shard, or null without a connection
   * @param shard the id
   */
  public versionOf(shard: number): number | null {
    const peer = this.connections.get(shard)
    if (peer?.channel === undefined || peer.channel === null) return null

    return peer.version
  }

  /**
   * Whether shards come and go through discovery
   */
  public get isDynamic(): boolean {
    return this.discovery !== null
  }

  /**
   * Milliseconds a shard that left may still serve, 0 without discovery
   */
  public get grace(): number {
    return this.discovery?.grace ?? 0
  }

  /**
   * Whether this shard lost its place in the cluster
   */
  public get isFenced(): boolean {
    return this.fenced
  }

  /**
   * Calls back for each shard that joins
   * @param listener told the new id
   */
  public onJoin(listener: ShardMembership): this {
    this.joiners.add(listener)
    return this
  }

  /**
   * Stops calling a join listener
   * @param listener one given to onJoin
   */
  public offJoin(listener: ShardMembership): this {
    this.joiners.delete(listener)
    return this
  }

  /**
   * Calls back for each shard that leaves
   * @param listener told the id that left
   */
  public onLeave(listener: ShardMembership): this {
    this.leavers.add(listener)
    return this
  }

  /**
   * Stops calling a leave listener
   * @param listener one given to onLeave
   */
  public offLeave(listener: ShardMembership): this {
    this.leavers.delete(listener)
    return this
  }

  /**
   * Calls back if this shard loses its place and must stop serving
   * @param listener told once
   */
  public onFence(listener: ShardFence): this {
    this.fences.add(listener)
    return this
  }

  /**
   * Stops calling a fence listener
   * @param listener one given to onFence
   */
  public offFence(listener: ShardFence): this {
    this.fences.delete(listener)
    return this
  }

  /**
   * Counts since the link opened
   */
  public get stats(): ShardLinkStats {
    return { ...this.tally, departing: this.departures.size }
  }

  /**
   * False after close
   */
  public get isOpen(): boolean {
    return !this.closed
  }

  /**
   * Whether a topic has a listener
   * @param topic name to look up
   */
  public listens(topic: string): boolean {
    return this.listeners.has(topic)
  }

  /**
   * Stops listening on a topic
   * @param topic the topic
   */
  public off(topic: string): this {
    this.listeners.delete(topic)
    return this
  }

  /**
   * Hears everything other shards relay here, replacing any listener before it
   * @param listener called once per record
   */
  public onRelay(listener: ShardRelay): this {
    this.relayer = listener
    return this
  }

  /**
   * Stops hearing relayed records
   */
  public offRelay(): this {
    this.relayer = null
    return this
  }

  /**
   * Whether something hears relayed records
   */
  public get relays(): boolean {
    return this.relayer !== null
  }

  /**
   * Hears the raw bytes other shards send on one topic
   * @param topic the topic
   * @param listener gets each payload and the shard it came from
   */
  public onBytes(topic: string, listener: ShardBytesListener): this {
    this.routes.set(topic, {
      name: ShardLink.encoder.encode(topic),
      listener,
    })
    this.routeList = [...this.routes.values()]
    return this
  }

  /**
   * Stops hearing raw bytes on a topic
   * @param topic the topic
   */
  public offBytes(topic: string): this {
    if (this.routes.delete(topic)) {
      this.routeList = [...this.routes.values()]
    }

    return this
  }

  /**
   * Calls back each time a connection to another shard is lost
   * @param watcher told which shard
   */
  public watch(watcher: ShardWatcher): this {
    this.watchers.add(watcher)
    return this
  }

  /**
   * Stops calling a watcher
   * @param watcher one given to watch
   */
  public unwatch(watcher: ShardWatcher): this {
    this.watchers.delete(watcher)
    return this
  }

  /**
   * Answers requests on a topic, replacing any responder before it
   * @param topic the topic
   * @param responder returns the reply or a promise of it
   */
  public handle(topic: string, responder: ShardResponder): this {
    this.responders.set(topic, responder)
    return this
  }

  /**
   * Stops answering requests on a topic
   * @param topic the topic
   */
  public unhandle(topic: string): this {
    this.responders.delete(topic)
    return this
  }

  /**
   * Sends a message to one shard, false if it was dropped
   * @param shard the target
   * @param topic the topic
   * @param data anything structured clone can copy
   */
  public send(shard: number, topic: string, data: unknown): boolean {
    this.check(shard)

    return this.post({
      kind: 'send',
      from: this.id,
      to: shard,
      topic,
      id: 0,
      data,
      error: null,
    })
  }

  /**
   * Sends a message to every other shard and counts the ones it went to
   * @param topic the topic
   * @param data anything structured clone can copy
   */
  public broadcast(topic: string, data: unknown): number {
    if (this.closed) throw new Error('Link is closed')

    let reached = 0
    for (const shard of this.roster) {
      if (shard === this.id) continue

      const queued = this.post({
        kind: 'send',
        from: this.id,
        to: shard,
        topic,
        id: 0,
        data,
        error: null,
      })
      if (queued) reached += 1
    }

    return reached
  }

  /**
   * Sends raw bytes to several shards, encoded once
   * @param shards who gets them
   * @param topic the topic
   * @param bytes the payload
   */
  public relay(
    shards: readonly number[],
    topic: string,
    bytes: Uint8Array,
  ): void {
    if (this.closed) throw new Error('Link is closed')

    const head = this.headFor(topic, bytes.length)
    const size = head.length + bytes.length
    if (size + 2 > this.maxMessageSize) {
      throw new RangeError('Message is too large')
    }

    for (const shard of shards) {
      if (shard === this.id) continue
      const peer = this.connect(shard)
      if (peer === null || this.isBacked(peer, size)) {
        this.tally.shed += 1
        continue
      }

      this.tally.sent += 1
      this.append(peer, head, bytes, size)
    }
  }

  /**
   * Sends raw bytes to one shard after everything sent before, false if they were dropped
   * @param shard the target
   * @param topic the topic
   * @param bytes the payload
   */
  public sendBytes(shard: number, topic: string, bytes: Uint8Array): boolean {
    this.check(shard)

    const head = this.headFor(topic, bytes.length)
    const size = head.length + bytes.length
    if (size + 2 > this.maxMessageSize) {
      throw new RangeError('Message is too large')
    }

    if (shard === this.id) {
      const copy = bytes.slice()
      queueMicrotask((): void => {
        if (!this.closed) this.routes.get(topic)?.listener(copy, this.id)
      })
      return true
    }

    const peer = this.connect(shard)
    if (peer === null || this.isBacked(peer, size)) {
      this.tally.shed += 1
      return false
    }

    this.tally.sent += 1
    this.append(peer, head, bytes, size)
    return true
  }

  /**
   * Asks one shard something and waits for its reply
   * @param shard the target
   * @param topic the topic
   * @param data anything structured clone can copy
   */
  public request<T>(shard: number, topic: string, data: unknown): Promise<T> {
    this.check(shard)

    const id = ++this.nextId
    this.tally.requests += 1
    const resolvers = Promise.withResolvers<unknown>()
    const at = performance.now() + this.timeout
    this.waiting.set(id, { resolvers, shard, at })
    if (this.sweeper === null) this.arm(this.timeout)

    this.post({
      kind: 'request',
      from: this.id,
      to: shard,
      topic,
      id,
      data,
      error: null,
    })
    return resolvers.promise as Promise<T>
  }

  /**
   * Keeps a player's state for another shard to claim and returns their token
   * @param shard the new shard
   * @param state anything structured clone can copy
   */
  public handoff(shard: number, state: unknown): string {
    this.check(shard)

    const bytes = this.pack(state)
    const token = `${String(this.id)}.${crypto.randomUUID()}`
    const timer = setTimeout((): void => {
      this.tally.expired += 1
      this.forget(token)
    }, this.handoffTimeout)
    timer.unref()

    this.tally.handoffs += 1
    this.departures.set(token, { bytes, shard, taker: null, timer })
    return token
  }

  /**
   * Takes a handed off player from their old shard, or null
   * @param token from handoff
   */
  public async claim<T>(token: string): Promise<T | null> {
    const from = Number.parseInt(token, 10)
    if (!Number.isInteger(from) || !this.has(from)) return null

    const claim: Claim = { token, instance: this.instance }
    const bytes = await this.request<Uint8Array | null>(
      from,
      ShardLink.claimTopic,
      claim,
    )
    if (bytes === null) return null

    if (!this.closed) this.send(from, ShardLink.settledTopic, token)
    return deserialize(bytes) as T
  }

  /**
   * Takes back a player who never arrived, or null
   * @param token from handoff
   */
  public async recall<T>(token: string): Promise<T | null> {
    const departure = this.departures.get(token)
    if (departure === undefined) return null

    if (departure.taker !== null) {
      const gone = await this.replaced(departure.shard, departure.taker)
      if (!gone || this.departures.get(token) !== departure) return null
    }

    this.forget(token)
    this.tally.recalled += 1
    return deserialize(departure.bytes) as T
  }

  /**
   * Waits for every handoff to leave
   */
  public drain(): Promise<void> {
    if (this.departures.size === 0) return Promise.resolve()

    this.idle ??= Promise.withResolvers<undefined>()
    return this.idle.promise
  }

  /**
   * Handles a frame that came in from another shard
   * @param kind what the frame carries
   * @param body the frame without its kind
   */
  public accept(kind: number, body: Uint8Array): void {
    if (kind === ShardLink.relayKind) {
      this.unpack(body)
      return
    }

    const messages = this.batchOf(body)
    if (messages === null) return

    const from = messages[0]?.from
    if (from !== undefined && this.retries.size > 0) this.retries.delete(from)

    for (const message of messages) this.deliver(message)
  }

  /**
   * Handles a message that came in from another shard
   * @param message what was decoded
   */
  public deliver(message: ShardMessage): void {
    if (this.closed) return
    this.tally.received += 1

    switch (message.kind) {
      case 'send':
        this.hear(message)
        return
      case 'request':
        void this.answer(message)
        return
      case 'reply':
        this.settle(message.id, message.data, message.error)
    }
  }

  /**
   * Reads a batch of messages out of a frame, or null
   * @param body the frame without its kind
   */
  private batchOf(body: Uint8Array): readonly ShardMessage[] | null {
    let batch: unknown
    try {
      batch = deserialize(body)
    } catch (error) {
      this.logger.warn({ err: error }, 'Shard batch is invalid')
      return null
    }

    if (ShardLink.isBatch(batch)) return batch

    this.logger.warn({}, 'Shard batch is invalid')
    return null
  }

  /**
   * Whether something decoded is a list of messages
   * @param value what came out of the frame
   */
  private static isBatch(value: unknown): value is ShardMessage[] {
    if (!Array.isArray(value)) return false

    for (const item of value) {
      if (!ShardLink.isMessage(item)) return false
    }

    return true
  }

  /**
   * Whether something decoded looks like a message
   * @param value one entry of a batch
   */
  private static isMessage(value: unknown): value is ShardMessage {
    if (typeof value !== 'object' || value === null) return false
    if (!('kind' in value && 'from' in value && 'to' in value)) return false
    if (!('topic' in value && 'id' in value && 'error' in value)) return false

    const kind = value.kind
    return (
      (kind === 'send' || kind === 'request' || kind === 'reply') &&
      Number.isInteger(value.from) &&
      Number.isInteger(value.to) &&
      Number.isInteger(value.id) &&
      typeof value.topic === 'string' &&
      (value.error === null || typeof value.error === 'string')
    )
  }

  /**
   * Runs a topic's listener, logging whatever it throws
   * @param message what came in
   */
  private hear(message: ShardMessage): void {
    try {
      this.listeners.get(message.topic)?.(message.data, message.from)
    } catch (error) {
      this.logger.warn(
        { err: error, topic: message.topic, from: message.from },
        'Shard listener failed',
      )
    }
  }

  /**
   * Stops listening, drops connections and fails every waiting request
   */
  public async close(): Promise<void> {
    if (this.closed) return

    this.flusher()
    this.closed = true
    if (this.poller !== null) clearInterval(this.poller)
    this.poller = null
    for (const [shard, kept] of [...this.strangers]) {
      clearTimeout(kept.timer)
      this.strangers.delete(shard)
      for (const message of kept.messages) this.shed(message, 'Link is closed')
    }

    for (const id of [...this.waiting.keys()]) {
      this.settle(id, null, 'Link is closed')
    }

    for (const token of [...this.departures.keys()]) this.forget(token)

    if (this.sweeper !== null) clearTimeout(this.sweeper)
    this.sweeper = null
    this.relayer = null
    this.routes.clear()
    this.routeList = []
    this.watchers.clear()

    const peers = [...this.connections.values()]
    const channels = peers
      .map((peer: Peer): Channel | null => peer.channel ?? peer.dialling)
      .filter((channel: Channel | null): channel is Channel => channel !== null)
    for (const peer of peers) {
      if (peer.timer !== null) clearTimeout(peer.timer)
      peer.timer = null
      if (peer.dialAbort !== null) {
        const abort = peer.dialAbort
        peer.dialAbort = null
        abort.abort(new Error('Link is closed'))
      }
    }

    this.connections.clear()
    await Promise.allSettled(
      channels.map((channel: Channel): Promise<void> => channel.close()),
    )
    const kept = this.keepSocket()
    await this.server?.close()

    if (kept === null) {
      this.removeSocket()
      this.removeDirectory()
    } else {
      renameSync(kept.spare, kept.path)
    }

    await this.discovery?.leave().catch((err: unknown): void => {
      this.logger.warn({ err }, 'Shard could not leave')
    })
  }

  /**
   * Checks the id, peers and message size
   */
  private refusal(): string | null {
    if (!Number.isInteger(this.id) || this.id < 0) return 'Shard is invalid'
    if (this.id >= ShardLink.maxShards) return 'Shard is invalid'
    if (this.peers.size > ShardLink.maxShards) return 'Too many shards'
    if (this.peers.size > 0 && !this.peers.has(this.id)) {
      return 'Shard is invalid'
    }

    if (!Number.isInteger(this.maxMessageSize) || this.maxMessageSize < 1) {
      return 'Message size is invalid'
    }

    if (!Number.isInteger(this.maxBacklog) || this.maxBacklog < 1) {
      return 'Backlog is invalid'
    }

    if (this.handshake === null && !this.insecure && this.exposed()) {
      return 'Secret is missing'
    }

    return null
  }

  /**
   * Whether any shard is reachable remotely
   */
  private exposed(): boolean {
    if (this.discovery !== null) return true
    if (
      this.own !== null &&
      'hostname' in this.own &&
      !ShardLink.isLoopback(this.own.hostname)
    ) {
      return true
    }

    return [...this.peers.values()].some(
      (peer: ShardPeer): boolean =>
        'hostname' in peer && !ShardLink.isLoopback(peer.hostname),
    )
  }

  /**
   * Whether a host stays on the local loopback interface
   * @param host host name or IP literal
   */
  private static isLoopback(host: string): boolean {
    let plain = host.trim().toLowerCase()
    if (plain.startsWith('[') && plain.endsWith(']')) {
      plain = plain.slice(1, -1)
    }

    if (
      plain === 'localhost' ||
      plain === '::1' ||
      plain === '0:0:0:0:0:0:0:1'
    ) {
      return true
    }

    if (isIPv4(plain) && plain.startsWith('127.')) return true

    if (plain.startsWith('::ffff:')) {
      const mapped = plain.slice(7)
      return isIPv4(mapped) && mapped.startsWith('127.')
    }

    return false
  }

  /**
   * The handshake for a link's secret, or null
   * @param options link settings
   */
  private static handshakeFor(options: ShardLinkOptions): LinkHandshake | null {
    const secret = options.secret ?? Cluster.secret
    if (secret === null) return null
    if (secret.length === 0) throw new RangeError('Secret is empty')

    return new LinkHandshake(secret)
  }

  /**
   * Binds this shard's address, nothing for a lone shard
   */
  private async listen(): Promise<void> {
    const own = this.own
    if (own === null) return

    if ('unix' in own && this.localDirectory !== null) {
      mkdirSync(this.localDirectory, {
        /**
         * Safe across sibling workers starting together
         */
        recursive: true,
        /**
         * Restricts access to the cluster owner
         */
        mode: 0o700,
      })
      if (!lstatSync(this.localDirectory).isDirectory()) {
        throw new Error('Socket directory is invalid')
      }

      chmodSync(this.localDirectory, 0o700)
    }

    this.removeSocket()
    const bootstrap = new ServerBootstrap()
    if (!('unix' in own)) {
      bootstrap.options({
        /**
         * Caps open connections on the shard listener
         */
        maxConnections: ShardLink.maxShards * 4,
        /**
         * Caps open connections from one remote host
         */
        maxConnectionsPerAddress: ShardLink.maxShards * 2,
      })
    }

    this.server = await bootstrap
      .childHandler((channel: Channel): void => {
        this.frame(channel)
        channel.pipeline.addLast<ShardReceiver>(
          'shard',
          new ShardReceiver(
            this,
            this.handshake,
            this.timeout,
            this.sealedTo(this.id),
            (): void => {
              this.tally.refused += 1
            },
            this.gate,
          ),
        )
      })
      .bind(own)
    if ('unix' in own) chmodSync(own.unix, 0o600)
    this.socket = this.socketIdentity()
  }

  /**
   * Holds on to a socket file that a newer link bound at this shard's path, or null
   */
  private keepSocket(): KeptSocket | null {
    const own = this.own
    const current = this.socketIdentity()
    if (own === null || !('unix' in own)) return null
    if (current === null || current === this.socket) return null

    const spare = `${own.unix}.${this.instance}`
    linkSync(own.unix, spare)

    return { path: own.unix, spare }
  }

  /**
   * What tells this shard's Unix socket file from a later one, or null
   */
  private socketIdentity(): string | null {
    const own = this.own
    if (own === null || !('unix' in own)) return null

    const stats = statSync(own.unix, {
      /**
       * A missing file is an answer too
       */
      throwIfNoEntry: false,
    })

    return stats === undefined
      ? null
      : `${String(stats.ino)}:${String(stats.birthtimeMs)}`
  }

  /**
   * Deletes a stale Unix socket file
   */
  private removeSocket(): void {
    const own = this.own
    if (own !== null && 'unix' in own) rmSync(own.unix, { force: true })
  }

  /**
   * Removes the local cluster socket directory once no sockets remain inside
   */
  private removeDirectory(): void {
    if (this.localDirectory === null) return

    try {
      rmdirSync(this.localDirectory)
    } catch {
      return
    }
  }

  /**
   * Adds handshake sized length framing to a pipeline
   * @param channel the channel
   */
  private frame(channel: Channel): void {
    channel.pipeline
      .addLast<LengthFieldBasedFrameDecoder>(
        'frames',
        LinkGate.frames(LinkGate.handshakeFrame),
      )
      .addLast<LengthFieldPrepender>(
        'length',
        new LengthFieldPrepender({ lengthFieldLength: 4 }),
      )
  }

  /**
   * Throws for a shard outside the link
   * @param shard the target
   */
  private check(shard: number): void {
    if (this.closed) throw new Error('Link is closed')
    if (!Number.isInteger(shard) || shard < 0 || shard >= ShardLink.maxShards) {
      throw new RangeError('Shard is invalid')
    }
  }

  /**
   * Queues a message for its shard or delivers it here, false if it was dropped
   * @param message the message
   */
  private post(message: ShardMessage): boolean {
    if (message.to === this.id) {
      queueMicrotask((): void => {
        this.deliver(message)
      })
      return true
    }

    const peer = this.connect(message.to)
    if (peer === null) {
      if (this.hold(message)) return true

      this.shed(message, 'Shard is down')
      return false
    }

    if (this.isBacked(peer, 0)) {
      this.shed(message, 'Link is full')
      return false
    }

    this.tally.sent += 1
    this.frameRelay(peer)
    peer.queue.push(message)
    this.mark(peer)

    return true
  }

  /**
   * Keeps a message for a shard discovery hasn't listed yet, true if kept
   * @param message the message
   */
  private hold(message: ShardMessage): boolean {
    const shard = message.to
    if (this.discovery === null || this.closed || this.peers.has(shard)) {
      return false
    }

    const known = this.strangers.get(shard)
    if (known !== undefined) {
      if (known.messages.length >= ShardLink.dialLimit) return false

      known.messages.push(message)
      return true
    }

    if (this.strangers.size >= 256) return false

    const timer = setTimeout((): void => {
      const gone = this.strangers.get(shard)
      this.strangers.delete(shard)
      for (const late of gone?.messages ?? []) this.shed(late, 'Shard is down')
    }, this.timeout)
    timer.unref()
    this.strangers.set(shard, { messages: [message], timer })
    this.tick()
    return true
  }

  /**
   * Sends what was kept for a shard that just joined
   * @param shard the new member
   */
  private welcome(shard: number): void {
    const kept = this.strangers.get(shard)
    if (kept === undefined) return

    clearTimeout(kept.timer)
    this.strangers.delete(shard)
    for (const message of kept.messages) this.post(message)
  }

  /**
   * Drops a message, failing it if it's a request
   * @param message what couldn't go
   * @param reason what a waiting request is told
   */
  private shed(message: ShardMessage, reason: string): void {
    this.tally.shed += 1
    if (message.kind === 'request') this.settle(message.id, null, reason)
  }

  /**
   * Whether a shard has too much waiting to take more
   * @param peer the connection
   * @param size bytes about to be added
   */
  private isBacked(peer: Peer, size: number): boolean {
    const channel = peer.channel
    if (channel !== null) return channel.pendingBytes > this.maxBacklog
    if (peer.queue.length >= ShardLink.dialLimit) return true

    const held = peer.parkedBytes + (peer.relayed?.readableBytes ?? 0)
    return held + size > this.maxBacklog
  }

  /**
   * Flushes a connection at the end of this turn
   * @param peer the connection
   */
  private mark(peer: Peer): void {
    if (peer.channel === null) return

    if (this.dirty.size === 0) queueMicrotask(this.flusher)
    this.dirty.add(peer)
  }

  /**
   * The topic and payload size as they go in front of a relayed payload
   * @param topic the topic
   * @param size payload bytes
   */
  private headFor(topic: string, size: number): Uint8Array {
    let head: Uint8Array | undefined
    if (topic === this.relayTopic && this.relayHead.length > 0) {
      head = this.relayHead
    } else {
      head = this.heads.get(topic)
      if (head === undefined) {
        const name = ShardLink.encoder.encode(topic)
        if (name.length > 0xffff) throw new RangeError('Topic is too long')

        head = new Uint8Array(name.length + 6)
        head[0] = name.length >>> 8
        head[1] = name.length & 0xff
        head.set(name, 2)
        if (this.heads.size >= ShardLink.headLimit) this.heads.clear()

        this.heads.set(topic, head)
      }

      this.relayTopic = topic
      this.relayHead = head
    }

    const at = head.length - 4
    head[at] = size >>> 24
    head[at + 1] = (size >>> 16) & 0xff
    head[at + 2] = (size >>> 8) & 0xff
    head[at + 3] = size & 0xff
    return head
  }

  /**
   * Whether a slice of bytes matches a cached byte array
   * @param expected cached bytes
   * @param body source buffer
   * @param start offset in body
   * @param size bytes to compare
   */
  private static matches(
    expected: Uint8Array,
    body: Uint8Array,
    start: number,
    size: number,
  ): boolean {
    for (let index = 0; index < size; index++) {
      if (expected[index] !== body[start + index]) return false
    }

    return true
  }

  /**
   * Who hears the topic written at one place of a frame, or null
   * @param body the frame
   * @param start where the topic begins
   * @param size its length in bytes
   */
  private routeAt(
    body: Uint8Array,
    start: number,
    size: number,
  ): BytesRoute | null {
    for (const route of this.routeList) {
      const name = route.name
      if (name.length === size && ShardLink.matches(name, body, start, size)) {
        return route
      }
    }

    return null
  }

  /**
   * Adds one relayed record to a connection's open frame
   * @param peer the connection
   * @param head topic and size
   * @param bytes the payload
   * @param size bytes of both
   */
  private append(
    peer: Peer,
    head: Uint8Array,
    bytes: Uint8Array,
    size: number,
  ): void {
    this.frameMessages(peer)
    if ((peer.relayed?.readableBytes ?? 0) + size > ShardLink.relayLimit + 1) {
      this.frameRelay(peer)
    }

    let relayed = peer.relayed
    if (relayed === null) {
      const spare = peer.spareRelayed
      if (spare !== null) {
        peer.spareRelayed = null
        if (
          peer.channel !== null &&
          peer.channel.pendingBytes === 0 &&
          spare.capacity >= size + 3
        ) {
          spare.clear()
          relayed = spare
        }
      }

      if (relayed === null) {
        const capacity = Math.max(peer.relayCapacity, size + 3)
        relayed = ByteBuf.allocate(
          capacity,
          Math.max(ByteBuf.defaultMaxCapacity, size + 3),
        )
      }

      peer.relayed = relayed
    }

    if (relayed.readableBytes === 0) {
      relayed.writeUint8(ShardLink.relayKind)
      relayed.writeUint16(this.id)
    }

    relayed.writeBytes(head).writeBytes(bytes)
    this.mark(peer)
  }

  /**
   * Turns a connection's queued messages into frames
   * @param peer the connection
   */
  private frameMessages(peer: Peer): void {
    const queue = peer.queue
    if (queue.length === 0) return
    peer.queue = []

    const limit = ShardLink.batchLimit
    for (let start = 0; start < queue.length; start += limit) {
      const batch =
        queue.length <= limit ? queue : queue.slice(start, start + limit)
      let bytes: Uint8Array
      try {
        bytes = serialize(batch, { binaryType: 'nodebuffer' })
      } catch {
        this.frameSingly(peer, batch)
        continue
      }

      if (bytes.length <= this.maxMessageSize) {
        this.emit(peer, ShardLink.messageKind, bytes)
      } else {
        this.frameSingly(peer, batch)
      }
    }
  }

  /**
   * Gives each message of an oversized batch its own frame
   * @param peer the connection
   * @param batch messages too big to share one
   */
  private frameSingly(peer: Peer, batch: readonly ShardMessage[]): void {
    for (const message of batch) {
      let single: Uint8Array
      try {
        single = serialize([message], { binaryType: 'nodebuffer' })
      } catch (err) {
        this.logger.warn({ err }, 'Shard message could not be serialised')
        if (message.kind === 'request') {
          this.settle(message.id, null, 'Message could not be serialised')
        } else if (message.kind === 'reply') {
          this.emitReplyError(peer, message, 'Message could not be serialised')
        }

        continue
      }

      if (single.length <= this.maxMessageSize) {
        this.emit(peer, ShardLink.messageKind, single)
      } else if (message.kind === 'request') {
        this.settle(message.id, null, 'Message is too large')
      } else if (message.kind === 'reply') {
        this.emitReplyError(peer, message, 'Message is too large')
      }
    }
  }

  /**
   * Sends a compact error reply after a reply fails to frame
   * @param peer the connection
   * @param message reply that could not be framed
   * @param error reason reported to the requester
   */
  private emitReplyError(
    peer: Peer,
    message: ShardMessage,
    error: string,
  ): void {
    const compact: ShardMessage = {
      kind: 'reply',
      from: message.from,
      to: message.to,
      topic: message.topic,
      id: message.id,
      data: null,
      error,
    }
    let bytes: Uint8Array
    try {
      bytes = serialize([compact], { binaryType: 'nodebuffer' })
    } catch {
      return
    }

    if (bytes.length <= this.maxMessageSize) {
      this.emit(peer, ShardLink.messageKind, bytes)
    }
  }

  /**
   * Turns a connection's relayed records into a frame, returning an uncopied buffer eligible for reuse
   * @param peer the connection
   */
  private frameRelay(peer: Peer): ByteBuf | null {
    const relayed = peer.relayed
    if (relayed === null || relayed.readableBytes === 0) return null

    const used = relayed.readableBytes
    if (used > peer.relayCapacity) {
      peer.relayCapacity = Math.min(ShardLink.relayLimit + 1, used)
    } else if (used * 4 < peer.relayCapacity) {
      peer.relayCapacity = Math.max(
        ShardLink.relayStart,
        peer.relayCapacity >>> 1,
      )
    }

    const copied = this.emit(peer, -1, relayed.toUint8Array())
    if (copied) {
      relayed.clear()
      return null
    }

    peer.relayed = null
    return peer.channel !== null && relayed.capacity <= ShardLink.relayLimit + 1
      ? relayed
      : null
  }

  /**
   * Writes a frame or parks it, true if the body can be reused
   * @param peer the connection
   * @param kind messages, relayed records or -1 if already in body
   * @param body what the frame carries
   */
  private emit(peer: Peer, kind: number, body: Uint8Array): boolean {
    const channel = peer.channel
    if (channel !== null) {
      return ShardLink.write(channel, peer.cipher, kind, body)
    }

    peer.parked.push({ kind, body })
    peer.parkedBytes += kind < 0 ? body.length - 1 : body.length
    return false
  }

  /**
   * Queues one frame on a channel, returning true if the caller may reuse body
   * @param channel where it goes
   * @param cipher seals the frame, or null
   * @param kind messages, relayed records or -1 if already in body
   * @param body what the frame carries
   */
  private static write(
    channel: Channel,
    cipher: LinkCipher | null,
    kind: number,
    body: Uint8Array,
  ): boolean {
    if (cipher !== null) {
      const lead =
        kind < 0
          ? null
          : kind === ShardLink.relayKind
            ? ShardLink.relayLead
            : ShardLink.messageLead
      cipher.sealTo(channel, body, lead)
      return true
    }

    if (kind < 0) {
      const size = body.length
      if (size <= ShardLink.stagedBelow) {
        const offset = channel.reserve(size + 4)
        if (offset >= 0) {
          const target = channel.stagingBuffer
          target[offset] = size >>> 24
          target[offset + 1] = (size >>> 16) & 0xff
          target[offset + 2] = (size >>> 8) & 0xff
          target[offset + 3] = size & 0xff
          ByteBuf.copyBytes(body, 0, target, offset + 4, size)
          channel.commit()
          return true
        }
      }

      const headOffset = channel.reserve(4)
      if (headOffset >= 0) {
        const target = channel.stagingBuffer
        target[headOffset] = size >>> 24
        target[headOffset + 1] = (size >>> 16) & 0xff
        target[headOffset + 2] = (size >>> 8) & 0xff
        target[headOffset + 3] = size & 0xff
        channel.commit()
      } else {
        const head = new Uint8Array(4)
        head[0] = size >>> 24
        head[1] = (size >>> 16) & 0xff
        head[2] = (size >>> 8) & 0xff
        head[3] = size & 0xff
        channel.queueOutbound(head)
      }

      channel.send(body)
      return false
    }

    const size = body.length + 1
    if (size <= ShardLink.stagedBelow) {
      const offset = channel.reserve(size + 4)
      if (offset >= 0) {
        const target = channel.stagingBuffer
        target[offset] = size >>> 24
        target[offset + 1] = (size >>> 16) & 0xff
        target[offset + 2] = (size >>> 8) & 0xff
        target[offset + 3] = size & 0xff
        target[offset + 4] = kind
        ByteBuf.copyBytes(body, 0, target, offset + 5, body.length)
        channel.commit()
        return true
      }
    }

    const headOffset = channel.reserve(5)
    if (headOffset >= 0) {
      const target = channel.stagingBuffer
      target[headOffset] = size >>> 24
      target[headOffset + 1] = (size >>> 16) & 0xff
      target[headOffset + 2] = (size >>> 8) & 0xff
      target[headOffset + 3] = size & 0xff
      target[headOffset + 4] = kind
      channel.commit()
    } else {
      const head = new Uint8Array(5)
      head[0] = size >>> 24
      head[1] = (size >>> 16) & 0xff
      head[2] = (size >>> 8) & 0xff
      head[3] = size & 0xff
      head[4] = kind
      channel.queueOutbound(head)
    }

    channel.send(body)
    return false
  }

  /**
   * Hands relayed records from a frame to the listener
   * @param body the frame without its kind
   */
  private unpack(body: Uint8Array): void {
    if (this.closed || body.length < 2) return

    const relayer = this.relayer
    const from = ((body[0] ?? 0) << 8) | (body[1] ?? 0)
    let at = 2
    while (at + 6 <= body.length) {
      const named = ((body[at] ?? 0) << 8) | (body[at + 1] ?? 0)
      const sized = at + 2 + named
      if (sized + 4 > body.length) return

      const size =
        (((body[sized] ?? 0) << 24) |
          ((body[sized + 1] ?? 0) << 16) |
          ((body[sized + 2] ?? 0) << 8) |
          (body[sized + 3] ?? 0)) >>>
        0
      const start = sized + 4
      if (start + size > body.length) return

      this.tally.received += 1
      const route =
        this.routeList.length === 0 ? null : this.routeAt(body, at + 2, named)
      const payload = body.slice(start, start + size)
      try {
        if (route !== null) route.listener(payload, from)
        else relayer?.(this.topicAt(body, at + 2, named), payload, from)
      } catch (error) {
        this.logger.warn({ err: error, from }, 'Shard listener failed')
      }

      at = start + size
    }
  }

  /**
   * Reads a topic out of a frame
   * @param body the frame
   * @param start where the topic begins
   * @param size its length in bytes
   */
  private topicAt(body: Uint8Array, start: number, size: number): string {
    const known = this.heardBytes
    if (known.length === size && ShardLink.matches(known, body, start, size)) {
      return this.heardTopic
    }

    let hash = 0x811c9dc5
    for (let index = 0; index < size; index++) {
      hash = Math.imul(hash ^ (body[start + index] ?? 0), 0x01000193)
    }

    const cached = this.heardCache.get(hash)
    if (
      cached?.bytes.length === size &&
      ShardLink.matches(cached.bytes, body, start, size)
    ) {
      this.heardBytes = cached.bytes
      this.heardTopic = cached.name
      return cached.name
    }

    const name = utf8Slice.call(body, start, start + size)
    const copy = body.slice(start, start + size)
    if (this.heardCache.size >= ShardLink.headLimit) this.heardCache.clear()

    this.heardCache.set(hash, { bytes: copy, name })
    this.heardBytes = copy
    this.heardTopic = name
    return name
  }

  /**
   * Sends everything waiting for a connection
   * @param peer the connection
   */
  private transmit(peer: Peer): void {
    const channel = peer.channel
    if (channel === null) return

    const parked = peer.parked
    if (parked.length > 0) {
      peer.parked = []
      peer.parkedBytes = 0
      for (const frame of parked) {
        ShardLink.write(channel, peer.cipher, frame.kind, frame.body)
      }
    }

    this.frameMessages(peer)
    const sent = this.frameRelay(peer)
    channel.flush()
    if (sent !== null && peer.relayed === null) {
      if (channel.pendingBytes === 0) {
        sent.clear()
        peer.relayed = sent
      } else {
        peer.spareRelayed = sent
      }
    }
  }

  /**
   * The connection to a shard, started if there isn't one, or null
   * @param shard the shard
   */
  private connect(shard: number): Peer | null {
    const existing = this.connections.get(shard)
    if (existing !== undefined) return existing

    const address = this.peers.get(shard)
    if (address === undefined) return null

    const retry = this.retries.get(shard)
    if (retry !== undefined && performance.now() < retry.until) return null

    const dialAbort = new AbortController()
    const peer: Peer = {
      channel: null,
      dialling: null,
      dialAbort,
      queue: [],
      relayed: null,
      spareRelayed: null,
      relayCapacity: ShardLink.relayStart,
      parked: [],
      parkedBytes: 0,
      cipher: null,
      version: 0,
      timer: null,
    }
    this.connections.set(shard, peer)

    peer.timer = setTimeout((): void => {
      peer.timer = null
      if (peer.dialAbort !== null) {
        const abort = peer.dialAbort
        peer.dialAbort = null
        abort.abort(new Error('Dial timed out'))
      }

      this.lose(shard, peer)
      void peer.dialling?.close()
    }, this.timeout)
    peer.timer.unref()

    new Bootstrap()
      .handler((channel: Channel): void => {
        this.frame(channel)
      })
      .options({
        /**
         * Room well past the backlog the link sheds at
         */
        maxPendingBytes: this.maxBacklog * 2 + this.maxMessageSize,
        /**
         * Bounds the TCP connect before the handshake starts
         */
        connectTimeout: this.timeout,
      })
      .connect(address, {
        /**
         * Cancels the dial on timeout, peer loss or link close
         */
        signal: dialAbort.signal,
      })
      .then(
        (channel: Channel): void => {
          peer.dialAbort = null
          this.opened(shard, peer, channel)
        },
        (error: unknown): void => {
          peer.dialAbort = null
          this.lose(shard, peer, ShardLink.reasonFor(error))
        },
      )
    return peer
  }

  /**
   * What waiting requests hear about a failed dial
   * @param error what connect threw
   */
  private static reasonFor(error: unknown): string {
    const cause = error instanceof Error ? error.cause : null
    const code =
      typeof cause === 'object' && cause !== null && 'code' in cause
        ? cause.code
        : null

    return code === 'ECONNREFUSED' || code === 'ENOENT'
      ? ShardLink.stopped
      : 'Shard is down'
  }

  /**
   * Sets up a new outgoing connection
   * @param shard the shard
   * @param peer the connection record
   * @param channel the new channel
   */
  private opened(shard: number, peer: Peer, channel: Channel): void {
    if (this.closed || this.connections.get(shard) !== peer) {
      void channel.close()
      return
    }

    peer.dialling = channel
    void channel.closed.then((): void => {
      if (this.connections.get(shard) === peer) this.lose(shard, peer)
    })

    const dialler = new ShardDialler(
      this.handshake,
      this.sealedTo(shard),
      (agreement: Agreement): void => {
        this.trust(shard, peer, channel, agreement)
      },
      (reason: string): void => {
        this.lose(shard, peer, reason)
        void channel.close()
      },
    )
    channel.pipeline.addLast<ShardDialler>('handshake', dialler)
    channel.writeAndFlush(dialler.hello)
  }

  /**
   * Whether frames to a shard get sealed
   * @param shard the shard
   */
  private sealedTo(shard: number): boolean {
    const address = this.peers.get(shard)

    return (
      this.handshake !== null && address !== undefined && 'hostname' in address
    )
  }

  /**
   * Flushes the backlog to a ready connection
   * @param shard the shard it reaches
   * @param peer the connection record
   * @param channel its channel
   * @param agreement version and cipher from the handshake
   */
  private trust(
    shard: number,
    peer: Peer,
    channel: Channel,
    agreement: Agreement,
  ): void {
    if (!channel.isActive) return

    if (peer.timer !== null) clearTimeout(peer.timer)
    peer.timer = null
    peer.dialling = null
    this.gate.widen(channel.pipeline)
    this.retries.delete(shard)
    this.tally.connects += 1
    peer.cipher = agreement.cipher
    peer.version = agreement.version
    peer.channel = channel
    this.transmit(peer)
  }

  /**
   * Forgets a connection that failed and fails requests waiting on it
   * @param shard the shard
   * @param peer the failed connection
   * @param reason what waiting requests are told
   */
  private lose(shard: number, peer: Peer, reason = 'Shard is down'): void {
    const current = this.connections.get(shard) === peer
    if (current) this.connections.delete(shard)
    if (peer.channel !== null) this.tally.drops += 1
    if (peer.timer !== null) clearTimeout(peer.timer)
    peer.timer = null
    if (peer.dialAbort !== null) {
      const abort = peer.dialAbort
      peer.dialAbort = null
      abort.abort(new Error(reason))
    }
    peer.queue = []
    peer.parked = []
    peer.parkedBytes = 0
    peer.relayed = null
    peer.spareRelayed = null
    this.dirty.delete(peer)
    this.flushing.delete(peer)

    for (const [id, waiting] of this.waiting) {
      if (waiting.shard === shard) this.settle(id, null, reason)
    }

    if (!current || this.closed) return

    const failures = (this.retries.get(shard)?.failures ?? 0) + 1
    const delay = Math.min(
      ShardLink.maxRetryDelay,
      ShardLink.firstRetryDelay * 2 ** (failures - 1),
    )
    this.retries.set(shard, { failures, until: performance.now() + delay })
    for (const watcher of this.watchers) watcher(shard)
  }

  /**
   * Sets the timer that fails late requests
   * @param delay milliseconds from now
   */
  private arm(delay: number): void {
    this.sweeper = setTimeout(
      (): void => {
        this.sweeper = null
        this.sweep()
      },
      Math.max(1, delay),
    )
    this.sweeper.unref()
  }

  /**
   * Fails every request past its time and waits for the next one
   */
  private sweep(): void {
    const now = performance.now()

    for (const [id, waiting] of this.waiting) {
      if (waiting.at > now) {
        this.arm(waiting.at - now)
        return
      }

      this.settle(id, null, 'Request timed out')
    }
  }

  /**
   * Runs the responder for a request and sends the reply back
   * @param request the request
   */
  private async answer(request: ShardMessage): Promise<void> {
    const responder = this.responders.get(request.topic)
    if (responder === undefined) {
      this.reply(request, null, 'Topic has no handler')
      return
    }

    try {
      const data: unknown = await responder(request.data, request.from)
      this.reply(request, data, null)
    } catch (cause) {
      this.reply(
        request,
        null,
        cause instanceof Error ? cause.message : 'Request failed',
      )
    }
  }

  /**
   * Sends a reply unless the link closed meanwhile
   * @param request what it answers
   * @param data the reply
   * @param error why it failed, or null
   */
  private reply(
    request: ShardMessage,
    data: unknown,
    error: string | null,
  ): void {
    if (this.closed) return

    this.post({
      kind: 'reply',
      from: this.id,
      to: request.from,
      topic: request.topic,
      id: request.id,
      data,
      error,
    })
  }

  /**
   * Resolves or rejects a waiting request
   * @param id the request id
   * @param data the reply
   * @param error why it failed, or null
   */
  private settle(id: number, data: unknown, error: string | null): void {
    const waiting = this.waiting.get(id)
    if (waiting === undefined) return

    this.waiting.delete(id)
    if (error === null) {
      waiting.resolvers.resolve(data)
      return
    }

    this.tally.failures += 1
    waiting.resolvers.reject(
      error === ShardLink.stopped ? new ShardStoppedError() : new Error(error),
    )
  }

  /**
   * Copies a player's state into bytes
   * @param state anything structured clone can copy
   */
  private pack(state: unknown): Uint8Array {
    let bytes: Uint8Array
    try {
      bytes = serialize(state, { binaryType: 'nodebuffer' })
    } catch (cause) {
      throw new Error('State is invalid', { cause })
    }

    if (bytes.length > this.maxMessageSize - ShardLink.envelopeSize) {
      throw new RangeError('State is too large')
    }

    return bytes
  }

  /**
   * Lends a player to the shard they were sent to, or null
   * @param claim the token and who's asking
   * @param from the shard asking
   */
  private take(claim: Claim, from: number): Uint8Array | null {
    const departure = this.departures.get(claim.token)
    if (departure?.shard !== from || departure.taker !== null) return null

    departure.taker = claim.instance
    return departure.bytes
  }

  /**
   * Lets go of a player their new shard confirmed
   * @param token from handoff
   * @param from the shard confirming
   */
  private settled(token: string, from: number): void {
    const departure = this.departures.get(token)
    if (departure?.shard !== from || departure.taker === null) return

    this.tally.claimed += 1
    this.forget(token)
  }

  /**
   * True if a different process answers for a shard
   * @param shard the shard
   * @param instance the process that was there
   */
  private async replaced(shard: number, instance: string): Promise<boolean> {
    const deadline = performance.now() + this.timeout

    for (;;) {
      try {
        const current = await this.request<string>(
          shard,
          ShardLink.instanceTopic,
          null,
        )
        return current !== instance
      } catch (error) {
        const down = error instanceof Error && error.message === 'Shard is down'
        if (!down || performance.now() >= deadline) throw error
      }

      await Bun.sleep(ShardLink.retryDelay)
    }
  }

  /**
   * Checks the fence and starts a discovery read if none is running
   */
  private tick(): void {
    this.guard()
    if (this.reading || this.fenced || this.closed) return

    this.reading = true
    void this.refresh().finally((): void => {
      this.reading = false
    })
  }

  /**
   * Reads the cluster and applies what changed
   */
  private async refresh(): Promise<void> {
    const discovery = this.discovery
    if (discovery === null) return

    let members: readonly ShardMember[]
    try {
      members = await discovery.members()
    } catch (err) {
      this.logger.warn({ err }, 'Shard discovery failed')
      return
    }

    if (!this.closed && !this.fenced) this.apply(members)
    this.guard()
  }

  /**
   * Fences this shard once its place can no longer be vouched for
   */
  private guard(): void {
    const discovery = this.discovery
    if (discovery === null || this.fenced || !this.confirmed) return
    if (performance.now() < discovery.safeUntil()) return

    this.fence()
  }

  /**
   * Brings the peers in line with a discovery read
   * @param members every shard listed
   */
  private apply(members: readonly ShardMember[]): void {
    const listed = new Map<number, ShardPeer>()
    let present = false
    for (const member of members) {
      if (member.id !== this.id) {
        listed.set(member.id, member.address)
        continue
      }

      if (member.instance !== null && member.instance !== this.instance) {
        this.fence()
        return
      }

      present = true
    }

    if (present) this.confirmed = true
    else if (this.confirmed) {
      this.fence()
      return
    }

    const joined: number[] = []
    const left: number[] = []
    for (const shard of [...this.peers.keys()]) {
      if (shard !== this.id && !listed.has(shard)) {
        this.peers.delete(shard)
        left.push(shard)
      }
    }

    for (const [shard, address] of listed) {
      const known = this.peers.get(shard)
      this.peers.set(shard, address)
      if (known === undefined) joined.push(shard)
      else if (!ShardLink.same(known, address)) this.disconnect(shard)
    }

    if (joined.length === 0 && left.length === 0) return

    this.roster = ShardLink.sorted(this.peers.keys(), this.id)
    for (const shard of left) this.disconnect(shard)
    for (const shard of left) {
      for (const listener of [...this.leavers]) listener(shard)
    }

    for (const shard of joined) {
      this.welcome(shard)
      for (const listener of [...this.joiners]) listener(shard)
    }
  }

  /**
   * Drops the connection to a shard that left or moved
   * @param shard the id
   */
  private disconnect(shard: number): void {
    const peer = this.connections.get(shard)
    if (peer !== undefined) {
      const channel = peer.channel ?? peer.dialling
      this.lose(shard, peer)
      void channel?.close()
    }

    this.retries.delete(shard)
  }

  /**
   * Whether two addresses are the same place
   * @param left one address
   * @param right the other
   */
  private static same(left: ShardPeer, right: ShardPeer): boolean {
    if ('unix' in left || 'unix' in right) {
      return 'unix' in left && 'unix' in right && left.unix === right.unix
    }

    return left.hostname === right.hostname && left.port === right.port
  }

  /**
   * Gives up this shard's place for good
   */
  private fence(): void {
    if (this.fenced) return

    this.fenced = true
    if (this.poller !== null) clearInterval(this.poller)
    this.poller = null
    this.logger.warn({ shard: this.id }, 'Shard lost its place')
    for (const listener of [...this.fences]) listener()
  }

  /**
   * Drops a departure and settles drain after the last one
   * @param token from handoff
   */
  private forget(token: string): void {
    const departure = this.departures.get(token)
    if (departure === undefined) return

    clearTimeout(departure.timer)
    this.departures.delete(token)
    if (this.departures.size > 0) return

    this.idle?.resolve(undefined)
    this.idle = null
  }
}
