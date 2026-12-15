import type { QueuedMessage } from '../queued/index.ts'
import type { WebSocketSink } from '../sink/index.ts'

/**
 * Hands one queued message to a native socket and reports the outcome
 * @param socket native socket receiving the message
 * @param message queued payload or control frame
 * @param byteLength optional precomputed UTF-8 byte length for text messages
 */
export const sendMessage = (
  socket: WebSocketSink,
  message: QueuedMessage,
  byteLength?: number,
): 'sent' | 'taken' | 'refused' | 'closed' => {
  let status: number
  let size: number

  if (typeof message === 'string') {
    status =
      byteLength !== undefined && socket.sendTextSized !== undefined
        ? socket.sendTextSized(message, byteLength)
        : socket.sendText(message)
    size = message.length
  } else if (message instanceof Uint8Array) {
    status = socket.sendBinary(message)
    size = message.length
  } else if (message.kind === 'close') {
    socket.close(message.code, message.reason)
    return 'sent'
  } else {
    status =
      message.kind === 'ping'
        ? socket.ping(message.bytes)
        : socket.pong(message.bytes)
    size = message.bytes.length
  }

  if (status > 0) return 'sent'
  if (status < 0) return 'taken'
  if (socket.readyState !== 1) return 'closed'

  return size === 0 ? 'sent' : 'refused'
}
