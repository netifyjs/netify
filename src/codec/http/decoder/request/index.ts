import { DecoderError } from '../../../error/index.ts'
import { HttpMethod } from '../../method/index.ts'
import { HttpRequest } from '../../message/request/index.ts'
import { HttpResponseStatus } from '../../status/index.ts'
import { HttpVersion } from '../../version/index.ts'
import { HttpDecoderError } from '../error/index.ts'
import { HttpObjectDecoder } from '../object/index.ts'

/**
 * Server side decoder that reads HTTP/1.x requests
 * @class
 */
export class HttpRequestDecoder extends HttpObjectDecoder {
  /**
   * Method, target and version separated by spaces or tabs
   */
  private static readonly pattern: RegExp =
    /^([!#$%&'*+.^_`|~0-9A-Za-z-]+)[ \t]+(\S+)[ \t]+(HTTP\/\d\.\d)[ \t]*$/

  /**
   * Builds a request head, refusing anything but HTTP/1.x
   * @param line first line of the request
   */
  protected createMessage(line: string): HttpRequest {
    const match = HttpRequestDecoder.pattern.exec(line)
    const method = match?.[1]
    const uri = match?.[2]
    const version = HttpVersion.parse(match?.[3] ?? '')
    if (
      method === undefined ||
      uri === undefined ||
      !HttpRequest.isValidUri(uri)
    ) {
      throw new DecoderError('Request line is invalid')
    }

    if (version?.major !== 1) {
      throw new HttpDecoderError(
        'Version is unsupported',
        HttpResponseStatus.HTTP_VERSION_NOT_SUPPORTED,
      )
    }

    return new HttpRequest(HttpMethod.of(method), uri, version)
  }

  /**
   * Requests never rule out a body up front
   */
  protected isContentAlwaysEmpty(): boolean {
    return false
  }

  /**
   * Only a 101 response can switch protocols
   */
  protected isSwitchingProtocols(): boolean {
    return false
  }
}
