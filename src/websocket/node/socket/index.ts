import type * as net from 'node:net'
import { Buffer } from 'node:buffer'

import { Channel } from '../../../channel/connection/index.ts'
import type { Outbound } from '../../../channel/outbound/contract/index.ts'
import { CloseWebSocketFrame } from '../../../codec/websocket/frame/close/index.ts'
import { PingWebSocketFrame } from '../../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../../codec/websocket/frame/pong/index.ts'
import type {
  RuntimeWebSocket,
  RuntimeWebSocketHandler,
} from '../../../runtime/types/index.ts'
import { NodeTopicBatch } from '../batch/index.ts'
import type { NodeWebSocketServer } from '../server/index.ts'
import type { NodeChannelTransport } from '../transport/index.ts'
import { NodeWebSocketWire } from '../wire/index.ts'

/**
 * Server-side WebSocket implementation running on Node over a Netify Channel
 * @class
 */
export class NodeWebSocketAdapter<T> implements RuntimeWebSocket<T> {
  /**
   * Shared empty payload for control frames without data
   */
  private static readonly emptyBytes: Uint8Array = new Uint8Array(0)

  /**
   * Caller-owned state attached during upgrade
   */
  public data: T

  /**
   * Peer IP address
   */
  public readonly remoteAddress: string

  /**
   * Underlying Netify channel
   */
  private readonly channel: Channel

  /**
   * Outbound writer backing the channel
   */
  private readonly outbound: Outbound

  /**
   * Transport adapter beneath the channel
   */
  private readonly transport: NodeChannelTransport

  /**
   * Underlying Node socket
   */
  private readonly raw: net.Socket

  /**
   * Owning WebSocket server for pub-sub bookkeeping
   */
  private readonly server: NodeWebSocketServer<T>

  /**
   * Lifecycle callbacks and limits
   */
  private readonly handler: RuntimeWebSocketHandler<T>

  /**
   * Topics currently subscribed by this socket
   */
  private readonly subscribed: Set<string>

  /**
   * Published frames that go out ahead of its own
   */
  private readonly batch: NodeTopicBatch<T>

  /**
   * Server sweep tick of the latest inbound activity
   */
  private lastActivityTick: number

  /**
   * Whether a keep-alive ping has already gone out in this idle window
   */
  private idlePingSent: boolean

  /**
   * RFC 6455 ready state (1 open, 2 closing, 3 closed)
   */
  private state: number

  /**
   * Whether the close callback has already fired
   */
  private closeNotified: boolean

  /**
   * Close status code to report on close
   */
  private closeCode: number

  /**
   * Close reason to report on close
   */
  private closeReason: string

  /**
   * Whether the caller was told to wait for a drain
   */
  private owesDrain: boolean

  /**
   * Whether a check follows the next flush
   */
  private awaitingFlush: boolean

  /**
   * @param data caller state
   * @param remoteAddress peer IP
   * @param channel Netify channel with frame codecs installed
   * @param outbound outbound writer beneath the channel
   * @param transport transport adapter beneath the channel
   * @param raw Node socket beneath the channel
   * @param server owning server
   * @param handler WebSocket protocol settings and callbacks
   */
  public constructor(
    data: T,
    remoteAddress: string,
    channel: Channel,
    outbound: Outbound,
    transport: NodeChannelTransport,
    raw: net.Socket,
    server: NodeWebSocketServer<T>,
    handler: RuntimeWebSocketHandler<T>,
  ) {
    this.data = data
    this.remoteAddress = remoteAddress
    this.channel = channel
    this.outbound = outbound
    this.transport = transport
    this.raw = raw
    this.server = server
    this.handler = handler
    this.subscribed = new Set<string>()
    this.batch = server.topicBatch
    this.lastActivityTick = server.idleTick
    this.idlePingSent = false
    this.state = 1
    this.closeNotified = false
    this.closeCode = 1006
    this.closeReason = ''
    this.owesDrain = false
    this.awaitingFlush = false
  }

  /**
   * Current RFC 6455 ready state
   */
  public get readyState(): number {
    return this.state
  }

  /**
   * Whether the socket can accept outbound frames without backpressure
   */
  public get isWritable(): boolean {
    if (this.state !== 1) return false

    if (this.batch.isOpen) this.batch.settle()
    if (!this.channel.isWritable || this.transport.isBackpressured) return false

    const limit = this.handler.backpressureLimit
    if (limit > 0 && this.queuedBytes() >= limit) return false

    return true
  }

  /**
   * Sends a binary WebSocket message
   * @param bytes payload bytes
   */
  public sendBinary(bytes: Uint8Array): number {
    if (this.state !== 1) return 0
    if (this.batch.isOpen) this.batch.settle()

    const size = bytes.byteLength
    if (!this.checkBackpressure(size)) return 0

    const wire = NodeWebSocketWire.shared
    const offset = this.channel.reserve(wire.frameSize(size))
    if (offset >= 0) {
      wire.writeBinaryInto(this.channel.stagingBuffer, offset, bytes)
      this.channel.commit()
      this.channel.flushDirect()
      return this.deliveryStatus(size)
    }

    this.channel.sendShared(wire.encodeBinary(bytes))
    return this.deliveryStatus(size)
  }

  /**
   * Sends a UTF-8 text WebSocket message
   * @param text message text
   * @param byteLength optional precomputed UTF-8 byte length
   */
  public sendText(text: string, byteLength?: number): number {
    if (this.state !== 1) return 0
    if (this.batch.isOpen) this.batch.settle()

    const size = byteLength ?? Buffer.byteLength(text, 'utf8')
    if (!this.checkBackpressure(size)) return 0

    const wire = NodeWebSocketWire.shared
    const offset = this.channel.reserve(wire.frameSize(size))
    if (offset >= 0) {
      wire.writeTextInto(this.channel.stagingBuffer, offset, text, size)
      this.channel.commit()
      this.channel.flushDirect()
      return this.deliveryStatus(size)
    }

    this.channel.sendShared(wire.encodeText(text, size))
    return this.deliveryStatus(size)
  }

  /**
   * Sends a UTF-8 text WebSocket message using a precomputed UTF-8 byte length
   * @param text message text
   * @param byteLength exact UTF-8 byte length
   */
  public sendTextSized(text: string, byteLength: number): number {
    return this.sendText(text, byteLength)
  }

  /**
   * Sends a pre-encoded unmasked RFC 6455 frame directly to the channel
   * @param framed immutable wire bytes
   * @param payloadBytes payload length in bytes
   */
  public sendPreframed(framed: Uint8Array, payloadBytes: number): number {
    if (this.state !== 1) return 0
    if (this.batch.isOpen) this.batch.settle()
    if (!this.checkBackpressure(payloadBytes)) return 0

    this.channel.sendShared(framed)
    return this.deliveryStatus(payloadBytes)
  }

  /**
   * Sends published frames that were already counted as delivered
   * @param framed whole frames joined together
   * @param payloadBytes bytes of payload in them
   */
  public sendBatch(framed: Uint8Array, payloadBytes: number): void {
    if (this.state !== 1) return

    const limit = this.handler.backpressureLimit
    if (
      this.handler.closeOnBackpressureLimit &&
      limit > 0 &&
      this.queuedBytes() + framed.byteLength > limit
    ) {
      this.closeCode = 1008
      this.closeReason = ''
      this.terminate()
      return
    }

    this.channel.sendShared(framed)
    this.deliveryStatus(payloadBytes)
  }

  /**
   * Whether a full batch fits without any backpressure
   */
  public get hasRoom(): boolean {
    if (this.transport.isBackpressured) return false

    const queued =
      this.channel.pendingBytes + this.raw.writableLength + NodeTopicBatch.limit
    const limit = this.handler.backpressureLimit
    return (
      queued <= Channel.defaultHighWaterMark && (limit <= 0 || queued <= limit)
    )
  }

  /**
   * Sends a ping control frame
   * @param bytes optional ping payload
   */
  public ping(bytes?: Uint8Array): number {
    if (this.state !== 1) return 0
    if (this.batch.isOpen) this.batch.settle()

    const payload = bytes ?? NodeWebSocketAdapter.emptyBytes
    if (!this.checkBackpressure(2 + payload.byteLength)) return 0

    this.channel.writeAndFlush(new PingWebSocketFrame(payload))
    return this.deliveryStatus(payload.byteLength)
  }

  /**
   * Sends a pong control frame
   * @param bytes optional pong payload
   */
  public pong(bytes?: Uint8Array): number {
    if (this.state !== 1) return 0
    if (this.batch.isOpen) this.batch.settle()

    const payload = bytes ?? NodeWebSocketAdapter.emptyBytes
    if (!this.checkBackpressure(2 + payload.byteLength)) return 0

    this.channel.writeAndFlush(new PongWebSocketFrame(payload))
    return this.deliveryStatus(payload.byteLength)
  }

  /**
   * Replies to a peer ping unless the socket is backpressured
   * @param payload ping payload bytes to echo
   */
  public replyPong(payload: Uint8Array): void {
    if (this.state !== 1) return
    if (this.batch.isOpen) this.batch.settle()

    const frameSize = 2 + payload.byteLength
    if (!this.checkBackpressure(frameSize)) return
    if (!this.channel.isWritable || this.transport.isBackpressured) return

    const limit = this.handler.backpressureLimit
    if (limit > 0 && this.queuedBytes() + frameSize > limit) return

    this.channel.writeAndFlush(new PongWebSocketFrame(payload))
  }

  /**
   * Starts a graceful close handshake
   * @param code RFC 6455 close code
   * @param reason close reason text
   */
  public close(code = 1000, reason = ''): void {
    if (this.state >= 2) return
    if (this.batch.isOpen) this.batch.settle()

    this.state = 2
    this.closeCode = code
    this.closeReason = reason

    try {
      this.channel.writeAndFlush(new CloseWebSocketFrame(code, reason))
    } catch {
      this.terminate()
      return
    }

    void this.channel.close()
  }

  /**
   * Abruptly closes the underlying socket
   */
  public terminate(): void {
    if (this.state === 3) return

    this.state = 3
    this.transport.terminate()
    this.finishClose(this.closeCode, this.closeReason)
  }

  /**
   * Batches socket writes issued inside the callback
   * @param callback batched writes
   */
  public cork(callback: () => void): void {
    if (this.batch.isOpen) this.batch.settle()
    this.raw.cork()
    try {
      callback()
    } finally {
      if (this.batch.isOpen) this.batch.settle()
      this.channel.flushDirect()
      this.outbound.send()
      this.raw.uncork()
    }
  }

  /**
   * Subscribes this socket to a topic
   * @param topic topic name
   */
  public subscribe(topic: string): void {
    if (this.state !== 1 || this.subscribed.has(topic)) return

    this.subscribed.add(topic)
    this.server.addSubscription(topic, this)
  }

  /**
   * Unsubscribes this socket from a topic
   * @param topic topic name
   */
  public unsubscribe(topic: string): void {
    if (!this.subscribed.delete(topic)) return

    this.server.removeSubscription(topic, this)
  }

  /**
   * Reports whether this socket is subscribed to a topic
   * @param topic topic name
   */
  public isSubscribed(topic: string): boolean {
    return this.subscribed.has(topic)
  }

  /**
   * Queued outbound bytes not yet flushed to the kernel
   */
  public getBufferedAmount(): number {
    if (this.batch.isOpen) this.batch.settle()

    const channelBuffered = this.channel.isReading
      ? 0
      : this.channel.pendingBytes

    return channelBuffered + this.raw.writableLength
  }

  /**
   * Publishes a message to every other subscriber of a topic
   * @param topic topic name
   * @param message binary or text payload
   */
  public publish(topic: string, message: Uint8Array | string): number {
    return this.server.publishExcluding(topic, message, this)
  }

  /**
   * Pauses incoming frames
   */
  public pause(): void {
    this.raw.pause()
  }

  /**
   * Resumes incoming frames
   */
  public resume(): void {
    this.raw.resume()
  }

  /**
   * Marks recent inbound traffic against the shared idle sweep counter
   */
  public resetIdle(): void {
    this.lastActivityTick = this.server.idleTick
    this.idlePingSent = false
  }

  /**
   * Evaluates idle inactivity during a shared server sweep
   * @param tick current server sweep tick
   * @param timeoutTicks ticks allowed before closing
   * @param pingTicks ticks before emitting a keep-alive ping, or 0
   */
  public checkIdle(
    tick: number,
    timeoutTicks: number,
    pingTicks: number,
  ): void {
    if (this.state !== 1) return

    const elapsed = tick - this.lastActivityTick
    if (elapsed > timeoutTicks) {
      this.closeCode = 1001
      this.closeReason = ''
      this.terminate()
      return
    }

    if (pingTicks > 0 && !this.idlePingSent && elapsed >= pingTicks) {
      this.idlePingSent = true
      this.ping()
    }
  }

  /**
   * Records a remote close frame and completes the handshake
   * @param code peer close code, or null
   * @param reason peer close reason
   */
  public handleRemoteClose(code: number | null, reason: string): void {
    if (this.batch.isOpen) this.batch.settle()

    this.closeCode = code ?? 1005
    this.closeReason = reason
    if (this.state === 1) {
      this.state = 2
      try {
        this.channel.writeAndFlush(new CloseWebSocketFrame(code, reason))
      } catch {
        this.terminate()
        return
      }

      void this.channel.close()
      return
    }

    if (this.state === 2) {
      void this.channel.close()
    }
  }

  /**
   * Fires the drain callback a backpressured send is still owed
   */
  public notifyDrain(): void {
    if (!this.owesDrain || !this.isWritable) return

    this.owesDrain = false
    this.handler.drain?.(this)
  }

  /**
   * Cleans up subscriptions and fires close once
   * @param code close status code
   * @param reason close reason text
   */
  public finishClose(code?: number, reason?: string): void {
    if (this.closeNotified) return

    this.closeNotified = true
    this.state = 3

    for (const topic of this.subscribed) {
      this.server.removeSubscription(topic, this)
    }

    this.subscribed.clear()
    this.server.removeSocket(this)
    this.handler.close(this, code ?? this.closeCode, reason ?? this.closeReason)
  }

  /**
   * Queued outbound bytes including writes queued during an active read
   */
  private queuedBytes(): number {
    return this.channel.pendingBytes + this.raw.writableLength
  }

  /**
   * Whether the queue still has room under the caller's limits
   * @param incomingBytes byte count about to be queued
   */
  private checkBackpressure(incomingBytes: number): boolean {
    const limit = this.handler.backpressureLimit
    if (limit <= 0) return true

    const queued = this.queuedBytes()
    if (queued + incomingBytes <= limit) return true

    if (this.handler.closeOnBackpressureLimit) {
      this.closeCode = 1008
      this.closeReason = ''
      this.terminate()
      return false
    }

    if (queued < limit || incomingBytes === 0) return true

    this.oweDrain()
    return false
  }

  /**
   * Reports Bun-compatible send status after queuing a frame
   * @param payloadBytes payload length
   */
  private deliveryStatus(payloadBytes: number): number {
    if (!this.channel.isWritable || this.transport.isBackpressured) {
      this.oweDrain()
      return -1
    }

    return payloadBytes > 0 ? payloadBytes : 1
  }

  /**
   * Remembers to fire drain once there's room again
   */
  private oweDrain(): void {
    this.owesDrain = true
    if (this.awaitingFlush || this.transport.isBackpressured) return

    this.awaitingFlush = true
    void this.channel.flushed().then(
      (): void => {
        this.awaitingFlush = false
        this.notifyDrain()
        if (this.owesDrain && this.state === 1) this.oweDrain()
      },
      (): void => {
        this.awaitingFlush = false
      },
    )
  }
}
