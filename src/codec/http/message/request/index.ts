import { HttpHeaders } from '../../headers/index.ts'
import type { HttpMethod } from '../../method/index.ts'
import { HttpVersion } from '../../version/index.ts'
import { HttpMessage } from '../head/index.ts'

/**
 * Request line and headers, with the body following separately
 * @class
 */
export class HttpRequest extends HttpMessage {
  /**
   * GET, POST and so on
   */
  public method: HttpMethod

  /**
   * Path and query, or an absolute URL for proxies
   */
  public uri: string

  /**
   * Builds a request head, HTTP/1.1 by default
   * @param method request method
   * @param uri path and query
   * @param version defaults to HTTP/1.1
   * @param headers any to start with
   */
  public constructor(
    method: HttpMethod,
    uri: string,
    version: HttpVersion = HttpVersion.HTTP_1_1,
    headers: HttpHeaders = new HttpHeaders(),
  ) {
    super(version, headers)

    this.method = method
    this.uri = uri
  }

  /**
   * Target has no spaces or control bytes
   * @param uri request target to check
   */
  public static isValidUri(uri: string): boolean {
    for (let index = 0; index < uri.length; index++) {
      const code = uri.charCodeAt(index)
      if (code <= 0x20 || code === 0x7f) return false
    }

    return uri !== ''
  }
}
