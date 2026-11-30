import { DecoderError } from '../../../error/index.ts'
import type { HttpMessage } from '../../message/head/index.ts'
import { HttpResponse } from '../../message/response/index.ts'
import { HttpResponseStatus } from '../../status/index.ts'
import { HttpVersion } from '../../version/index.ts'
import { HttpObjectDecoder } from '../object/index.ts'

/**
 * Client side decoder that reads HTTP/1.x responses
 * @class
 */
export class HttpResponseDecoder extends HttpObjectDecoder {
  /**
   * Version, three digit code and an optional reason
   */
  private static readonly pattern: RegExp =
    /^(HTTP\/\d\.\d)[ \t]+(\d{3})(?:[ \t]+(.*))?$/

  /**
   * Builds a response head, refusing anything but HTTP/1.x
   * @param line first line of the response
   */
  protected createMessage(line: string): HttpResponse {
    const match = HttpResponseDecoder.pattern.exec(line.trimStart())
    const version = HttpVersion.parse(match?.[1] ?? '')
    const code = match?.[2]
    if (match === null || code === undefined) {
      throw new DecoderError('Status line is invalid')
    }

    if (version?.major !== 1) throw new DecoderError('Version is unsupported')

    const reason = (match[3] ?? '').trim()
    const status = HttpResponseStatus.valueOf(
      Number(code),
      reason === '' ? undefined : reason,
    )
    return new HttpResponse(status, version)
  }

  /**
   * 1xx, 204 and 304 replies never carry a body
   * @param message head that has come in
   */
  protected isContentAlwaysEmpty(message: HttpMessage): boolean {
    if (!(message instanceof HttpResponse)) return false

    const code = message.status.code
    return (code >= 100 && code < 200) || code === 204 || code === 304
  }

  /**
   * True for 101 Switching Protocols
   * @param message head that has come in
   */
  protected isSwitchingProtocols(message: HttpMessage): boolean {
    return message instanceof HttpResponse && message.status.code === 101
  }
}
