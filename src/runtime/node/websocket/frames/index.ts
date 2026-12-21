import type { ByteBuf } from '../../../../buffer/index.ts'
import type { HandlerContext } from '../../../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../../../channel/handler/inbound/index.ts'
import { CorruptedFrameError } from '../../../../codec/websocket/error/index.ts'
import { BinaryWebSocketFrame } from '../../../../codec/websocket/frame/binary/index.ts'
import { CloseWebSocketFrame } from '../../../../codec/websocket/frame/close/index.ts'
import { ContinuationWebSocketFrame } from '../../../../codec/websocket/frame/continuation/index.ts'
import { WebSocketOpcode } from '../../../../codec/websocket/frame/opcode/index.ts'
import { PingWebSocketFrame } from '../../../../codec/websocket/frame/ping/index.ts'
import { PongWebSocketFrame } from '../../../../codec/websocket/frame/pong/index.ts'
import { TextWebSocketFrame } from '../../../../codec/websocket/frame/text/index.ts'
import { RuntimeBytesHelper } from '../../../bytes/index.ts'
import type {
  RuntimeBytes,
  RuntimeWebSocket,
  RuntimeWebSocketHandler,
} from '../../../types/index.ts'
import type { NodeWebSocketAdapter } from '../socket/index.ts'

/**
 * Message callback optionally accepting the precomputed UTF-8 byte length
 */
type SizedMessageCallback<T> = (
  socket: RuntimeWebSocket<T>,
  message: string | Uint8Array,
  byteLength?: number,
) => void

/**
 * Pipeline handler delivering decoded WebSocket frames to a NodeWebSocketAdapter
 * @class
 */
export class NodeWebSocketFrameHandler<T> extends InboundHandlerAdapter {
  /**
   * Runtime byte helpers cached for direct text decoding
   */
  private static readonly bytes: RuntimeBytes = RuntimeBytesHelper.shared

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
   * Message callback forwarding optional UTF-8 byte length
   */
  private readonly sizedMessage: SizedMessageCallback<T>

  /**
   * Hears about faults in the callbacks
   */
  private readonly report: (error: unknown) => void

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
   * @param report hears about faults in the callbacks
   */
  public constructor(
    socket: NodeWebSocketAdapter<T>,
    handler: RuntimeWebSocketHandler<T>,
    report: (error: unknown) => void,
  ) {
    super()

    this.socket = socket
    this.handler = handler
    this.sizedMessage = handler.message
    this.report = report
    this.fragmentKind = null
    this.fragmentChunks = []
    this.fragmentBytes = 0
  }

  /**
   * Receives a decoded frame directly from WebSocketFrameDecoder without wrapper allocations
   * @param opcode RFC 6455 four bit opcode
   * @param finalFragment whether the FIN bit is set
   * @param bytes unmasked backing byte array
   * @param start first payload byte index
   * @param length payload byte count
   * @param ascii whether every byte is already proven to be 7-bit ASCII
   */
  public receiveFrame(
    opcode: number,
    finalFragment: boolean,
    bytes: Uint8Array,
    start: number,
    length: number,
    ascii: boolean,
  ): void {
    this.socket.resetIdle()

    if (opcode === WebSocketOpcode.TEXT) {
      if (finalFragment) {
        const text =
          length === 0
            ? ''
            : ascii
              ? NodeWebSocketFrameHandler.bytes.latin1Slice(
                  bytes,
                  start,
                  start + length,
                )
              : NodeWebSocketFrameHandler.bytes.utf8Slice(
                  bytes,
                  start,
                  start + length,
                )
        this.sizedMessage(this.socket, text, length)
        return
      }

      const payload =
        length === 0
          ? NodeWebSocketFrameHandler.emptyBytes
          : bytes.subarray(start, start + length)
      this.beginFragment('text', payload)
      return
    }

    if (opcode === WebSocketOpcode.BINARY) {
      const payload =
        length === 0
          ? NodeWebSocketFrameHandler.emptyBytes
          : bytes.subarray(start, start + length)
      if (finalFragment) {
        this.handler.message(this.socket, payload)
        return
      }

      this.beginFragment('binary', payload)
      return
    }

    if (opcode === WebSocketOpcode.CONTINUATION) {
      const payload =
        length === 0
          ? NodeWebSocketFrameHandler.emptyBytes
          : bytes.subarray(start, start + length)
      this.appendFragment(payload, finalFragment)
      return
    }

    if (opcode === WebSocketOpcode.PING) {
      const payload =
        length === 0
          ? NodeWebSocketFrameHandler.emptyBytes
          : bytes.subarray(start, start + length)
      if (this.socket.readyState === 1) {
        this.socket.replyPong(payload)
      }

      if (this.socket.readyState === 1) {
        this.handler.ping?.(this.socket, payload)
      }

      return
    }

    if (opcode === WebSocketOpcode.PONG) {
      const payload =
        length === 0
          ? NodeWebSocketFrameHandler.emptyBytes
          : bytes.subarray(start, start + length)
      this.handler.pong?.(this.socket, payload)
    }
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

    if (message instanceof TextWebSocketFrame) {
      if (message.finalFragment) {
        const rawText = message.rawText
        const byteLength =
          rawText !== null
            ? message.textByteLength >= 0
              ? message.textByteLength
              : undefined
            : message.content.readableBytes
        this.sizedMessage(this.socket, message.text(), byteLength)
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
      return
    }

    if (message instanceof CloseWebSocketFrame) {
      this.socket.handleRemoteClose(message.statusCode, message.reasonText)
      return
    }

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
    }
  }

  /**
   * Closes with the status of a bad frame, or 1011 for any other fault
   * @param _context handler context
   * @param error decoder or pipeline error
   */
  public override exceptionCaught(
    _context: HandlerContext,
    error: unknown,
  ): void {
    if (error instanceof CorruptedFrameError) {
      this.socket.close(error.status, '')
      return
    }

    this.report(error)
    this.socket.close(1011, '')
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

    this.sizedMessage(this.socket, decoded, total)
  }

  /**
   * Extracts a Uint8Array view or copy from a frame ByteBuf
   * @param content frame payload buffer
   */
  private static bytesOf(content: ByteBuf): Uint8Array {
    const start = content.arrayOffset + content.readerIndex
    const end = content.arrayOffset + content.writerIndex
    if (start === end) return NodeWebSocketFrameHandler.emptyBytes

    return content.sharesBacking
      ? content.array.slice(start, end)
      : content.array.subarray(start, end)
  }
}
