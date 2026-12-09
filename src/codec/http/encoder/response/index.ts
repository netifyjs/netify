import { HttpResponse } from '../../message/response/index.ts'
import type { HttpResponseStatus } from '../../status/index.ts'
import { HttpVersion } from '../../version/index.ts'
import { HttpObjectEncoder } from '../object/index.ts'

/**
 * Server side encoder for HTTP responses
 * @class
 */
export class HttpResponseEncoder extends HttpObjectEncoder<HttpResponse> {
  /**
   * Cached HTTP/1.1 status lines by status instance
   */
  private static readonly statusLines: Map<HttpResponseStatus, Uint8Array> =
    new Map<HttpResponseStatus, Uint8Array>()

  /**
   * Takes response heads
   * @param message the outbound message
   */
  protected acceptsMessage(message: unknown): message is HttpResponse {
    return message instanceof HttpResponse
  }

  /**
   * Version, code and reason, such as HTTP/1.1 200 OK
   * @param message head being written
   */
  protected initialLine(message: HttpResponse): string {
    const { status, version } = message

    return `${version.text} ${String(status.code)} ${status.reasonPhrase}`
  }

  /**
   * Cached ASCII status line for HTTP/1.1 responses, or null
   * @param message head being written
   */
  protected override initialBytes(message: HttpResponse): Uint8Array | null {
    if (message.version !== HttpVersion.HTTP_1_1) return null

    const status = message.status
    const cached = HttpResponseEncoder.statusLines.get(status)
    if (cached !== undefined) return cached

    const line = `${message.version.text} ${String(status.code)} ${status.reasonPhrase}\r\n`
    const bytes = new Uint8Array(line.length)
    for (let index = 0; index < line.length; index++) {
      const code = line.charCodeAt(index)
      if (code > 0x7f) return null
      bytes[index] = code
    }

    if (HttpResponseEncoder.statusLines.size < 64) {
      HttpResponseEncoder.statusLines.set(status, bytes)
    }

    return bytes
  }
}
