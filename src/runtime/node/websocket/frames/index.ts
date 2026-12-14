import type { ByteBuf } from '../../../../buffer/index.ts'
import type { HandlerContext } from '../../../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../../../channel/handler/inbound/index.ts'
import { CorruptedFrameError } from '../../../../codec/websocket/error/index.ts'
import { BinaryWebSocketFrame } from '../../../../codec/websocket/frame/binary/index.ts'
import { CloseWebSocketFrame } from '../../../../codec/websocket/frame/close/index.ts'
import { ContinuationWebSocketFrame } from '../../../../codec/websocket/frame/continuation/index.ts'
import { PingWebSocketFrame } from '../../../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../../../codec/websocket/frame/pong/index.ts'
import { TextWebSocketFrame } from '../../../../codec/websocket/frame/text/index.ts'
import type { RuntimeWebSocketHandler } from '../../../types/index.ts'
import type { NodeWebSocketAdapter } from '../socket/index.ts'

/**
 * Pipeline handler delivering decoded WebSocket frames to a NodeWebSocketAdapter
 * @class
 */
export class NodeWebSocketFrameHandler<T> extends InboundHandlerAdapter {
  /**
   * Strict UTF-8 decoder for fragmented text messages
   */
  private static readonly textDecoder: TextDecoder = new TextDecoder('utf-8', {
    /**
     * Reject invalid UTF-8 sequences
     */
    fatal: true,
  })

  /**
   * Shared empty byte array for zero-length payloads
   */
  private static readonly emptyBytes: Uint8Array = new Uint8Array(0)

  /**
   * Active WebSocket adapter
   */
  private readonly socket: NodeWebSocketAdapter<T>

  /**
   * Caller lifecycle callbacks
   */
  private readonly handler: RuntimeWebSocketHandler<T>

  /**
   * Fragmented message kind currently being reassembled, or null
   */
  private fragmentKind: 'text' | 'binary' | null

  /**
   * Collected chunks of an in-flight fragmented message
   */
  private fragmentChunks: Uint8Array[]

  /**
   * Total byte length collected across fragments
   */
  private fragmentBytes: number

  /**
   * @param socket WebSocket adapter receiving events
   * @param handler caller lifecycle callbacks and limits
   */
  public constructor(
    socket: NodeWebSocketAdapter<T>,
    handler: RuntimeWebSocketHandler<T>,
  ) {
    super()

    this.socket = socket
    this.handler = handler
    this.fragmentKind = null
    this.fragmentChunks = []
    this.fragmentBytes = 0
  }

  /**
   * Forwards writability recovery to the WebSocket drain hook
   * @param context handler context
   */
  public override channelWritabilityChanged(context: HandlerContext): void {
    if (context.channel.isWritable) this.socket.notifyDrain()
  }

  /**
   * Dispatches decoded WebSocket frames
   * @param _context handler context
   * @param message decoded frame
   */
  public override channelRead(
    _context: HandlerContext,
    message: unknown,
  ): void {
    this.socket.resetIdle()

    if (message instanceof PingWebSocketFrame) {
      const payload = NodeWebSocketFrameHandler.bytesOf(message.content)
      if (this.socket.readyState === 1) {
        this.socket.replyPong(payload)
      }

      if (this.socket.readyState === 1) {
        this.handler.ping?.(this.socket, payload)
      }

      return
    }

    if (message instanceof PongWebSocketFrame) {
      const payload = NodeWebSocketFrameHandler.bytesOf(message.content)
      this.handler.pong?.(this.socket, payload)
      return
    }

    if (message instanceof CloseWebSocketFrame) {
      this.socket.handleRemoteClose(message.statusCode, message.reasonText)
      return
    }

    if (message instanceof TextWebSocketFrame) {
      if (message.finalFragment) {
        this.handler.message(this.socket, message.text())
        return
      }

      this.beginFragment(
        'text',
        NodeWebSocketFrameHandler.bytesOf(message.content),
      )
      return
    }

    if (message instanceof BinaryWebSocketFrame) {
      const payload = NodeWebSocketFrameHandler.bytesOf(message.content)
      if (message.finalFragment) {
        this.handler.message(this.socket, payload)
        return
      }

      this.beginFragment('binary', payload)
      return
    }

    if (message instanceof ContinuationWebSocketFrame) {
      this.appendFragment(
        NodeWebSocketFrameHandler.bytesOf(message.content),
        message.finalFragment,
      )
    }
  }

  /**
   * Closes the WebSocket with the protocol close status on decoder errors
   * @param _context handler context
   * @param error decoder or pipeline error
   */
  public override exceptionCaught(
    _context: HandlerContext,
    error: unknown,
  ): void {
    const status = error instanceof CorruptedFrameError ? error.status : 1002
    this.socket.close(status, '')
  }

  /**
   * Finishes closing after the channel goes inactive
   */
  public override channelInactive(): void {
    this.socket.finishClose()
  }

  /**
   * Starts reassembling a fragmented message
   * @param kind text or binary
   * @param first initial fragment bytes
   */
  private beginFragment(kind: 'text' | 'binary', first: Uint8Array): void {
    if (first.byteLength > this.handler.maxPayloadLength) {
      this.socket.close(1009, '')
      return
    }

    this.fragmentKind = kind
    this.fragmentChunks = [first]
    this.fragmentBytes = first.byteLength
  }

  /**
   * Appends a continuation fragment and delivers the complete message on FIN
   * @param chunk continuation bytes
   * @param isFinal whether this fragment ends the message
   */
  private appendFragment(chunk: Uint8Array, isFinal: boolean): void {
    if (this.fragmentKind === null) {
      this.socket.close(1002, '')
      return
    }

    const total = this.fragmentBytes + chunk.byteLength
    if (total > this.handler.maxPayloadLength) {
      this.fragmentKind = null
      this.fragmentChunks = []
      this.fragmentBytes = 0
      this.socket.close(1009, '')
      return
    }

    this.fragmentChunks.push(chunk)
    this.fragmentBytes = total
    if (!isFinal) return

    const joined = new Uint8Array(total)
    let offset = 0
    for (const part of this.fragmentChunks) {
      joined.set(part, offset)
      offset += part.byteLength
    }

    const kind = this.fragmentKind
    this.fragmentKind = null
    this.fragmentChunks = []
    this.fragmentBytes = 0

    if (kind === 'binary') {
      this.handler.message(this.socket, joined)
      return
    }

    let decoded: string
    try {
      decoded = NodeWebSocketFrameHandler.textDecoder.decode(joined)
    } catch {
      this.socket.close(1007, '')
      return
    }

    this.handler.message(this.socket, decoded)
  }

  /**
   * Extracts an owned Uint8Array from a frame ByteBuf
   * @param content frame payload buffer
   */
  private static bytesOf(content: ByteBuf): Uint8Array {
    const start = content.arrayOffset + content.readerIndex
    const end = content.arrayOffset + content.writerIndex
    if (start === end) return NodeWebSocketFrameHandler.emptyBytes

    return content.array.slice(start, end)
  }
}
