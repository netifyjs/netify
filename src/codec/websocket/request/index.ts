import { HttpHeaders } from '../../http/headers/index.ts'
import type { FullHttpRequest } from '../../http/message/full/request/index.ts'
import { HttpMethod } from '../../http/method/index.ts'
import type { WebSocketKey } from '../key/index.ts'

/**
 * Handshake rules every server applies to an upgrade request
 * @class
 */
export class WebSocketRequest {
  /**
   * One stateless instance for everyone
   */
  public static readonly shared: WebSocketRequest = new WebSocketRequest()

  /**
   * Has to be an HTTP/1.1 GET with Host, Connection upgrade and a proper key
   * @param request upgrade to check
   * @param key parsed Sec-WebSocket-Key header, or null
   */
  public refusal(
    request: FullHttpRequest,
    key: WebSocketKey | null,
  ): string | null {
    const host = request.headers.getOnly('host')

    if (request.method !== HttpMethod.GET) return 'Method is not allowed'
    if (!request.version.keepAliveDefault) return 'Version is unsupported'
    if (typeof host !== 'string' || HttpHeaders.trim(host) === '') {
      return 'Host header is invalid'
    }

    if (request.content.readableBytes > 0) return 'Upgrade body is not allowed'
    if (!request.headers.hasToken('connection', 'upgrade')) {
      return 'Connection header is invalid'
    }

    if (key?.isValid !== true) return 'Key is invalid'

    return null
  }
}
