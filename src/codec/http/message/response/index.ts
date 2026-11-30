import { HttpHeaders } from '../../headers/index.ts'
import type { HttpResponseStatus } from '../../status/index.ts'
import { HttpVersion } from '../../version/index.ts'
import { HttpMessage } from '../head/index.ts'

/**
 * Status line and headers, with the body following separately
 * @class
 */
export class HttpResponse extends HttpMessage {
  /**
   * Code and reason phrase
   */
  public status: HttpResponseStatus

  /**
   * Builds a response head, HTTP/1.1 by default
   * @param status code and phrase to send
   * @param version defaults to HTTP/1.1
   * @param headers any to start with
   */
  public constructor(
    status: HttpResponseStatus,
    version: HttpVersion = HttpVersion.HTTP_1_1,
    headers: HttpHeaders = new HttpHeaders(),
  ) {
    super(version, headers)

    this.status = status
  }
}
