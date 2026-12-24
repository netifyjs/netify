import { EncoderError } from '../../../../error/index.ts'
import { HttpRequest } from '../../message/request/index.ts'
import { HttpObjectEncoder } from '../object/index.ts'

/**
 * Client side encoder for HTTP requests
 * @class
 */
export class HttpRequestEncoder extends HttpObjectEncoder<HttpRequest> {
  /**
   * Takes request heads
   * @param message the outbound message
   */
  protected acceptsMessage(message: unknown): message is HttpRequest {
    return message instanceof HttpRequest
  }

  /**
   * Method, target and version, such as GET / HTTP/1.1
   * @param message head being written
   */
  protected initialLine(message: HttpRequest): string {
    if (!HttpRequest.isValidUri(message.uri)) {
      throw new EncoderError('Request target is invalid')
    }

    return `${message.method.name} ${message.uri} ${message.version.text}`
  }
}
