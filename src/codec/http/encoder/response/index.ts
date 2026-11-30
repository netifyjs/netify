import { HttpResponse } from '../../message/response/index.ts'
import { HttpObjectEncoder } from '../object/index.ts'

/**
 * Server side encoder for HTTP responses
 * @class
 */
export class HttpResponseEncoder extends HttpObjectEncoder<HttpResponse> {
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
}
