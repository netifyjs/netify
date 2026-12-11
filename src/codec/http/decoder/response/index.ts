import { DecoderError } from '../../../error/index.ts'
import type { HttpMessage } from '../../message/head/index.ts'
import { HttpResponse } from '../../message/response/index.ts'
import { HttpResponseStatus } from '../../status/index.ts'
import { HttpVersion } from '../../version/index.ts'
import { HttpObjectDecoder } from '../object/index.ts'

/**
 * Native UTF-8 slice method on Bun's Buffer prototype
 */
const utf8Slice = (
  Buffer.prototype as unknown as {
    readonly utf8Slice: (this: Uint8Array, start: number, end: number) => string
  }
).utf8Slice

/**
 * Native Latin-1 slice method on Bun's Buffer prototype
 */
const latin1Slice = (
  Buffer.prototype as unknown as {
    readonly latin1Slice: (
      this: Uint8Array,
      start: number,
      end: number,
    ) => string
  }
).latin1Slice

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
   * Builds a response head straight off raw status line bytes
   * @param bytes backing array
   * @param start first byte of the status line
   * @param end index just past the status line
   */
  protected override createMessageFromBytes(
    bytes: Uint8Array,
    start: number,
    end: number,
  ): HttpResponse {
    let cursor = start
    while (cursor < end && (bytes[cursor] === 0x20 || bytes[cursor] === 0x09)) {
      cursor += 1
    }

    if (
      cursor + 8 > end ||
      bytes[cursor] !== 0x48 ||
      bytes[cursor + 1] !== 0x54 ||
      bytes[cursor + 2] !== 0x54 ||
      bytes[cursor + 3] !== 0x50 ||
      bytes[cursor + 4] !== 0x2f ||
      bytes[cursor + 6] !== 0x2e
    ) {
      throw new DecoderError('Status line is invalid')
    }

    const major = bytes[cursor + 5] ?? 0
    const minor = bytes[cursor + 7] ?? 0
    if (major < 0x30 || major > 0x39 || minor < 0x30 || minor > 0x39) {
      throw new DecoderError('Status line is invalid')
    }

    cursor += 8
    const spaceStart = cursor
    while (cursor < end && (bytes[cursor] === 0x20 || bytes[cursor] === 0x09)) {
      cursor += 1
    }

    if (cursor === spaceStart || cursor + 3 > end) {
      throw new DecoderError('Status line is invalid')
    }

    const d0 = (bytes[cursor] ?? 0) - 0x30
    const d1 = (bytes[cursor + 1] ?? 0) - 0x30
    const d2 = (bytes[cursor + 2] ?? 0) - 0x30
    if (d0 < 0 || d0 > 9 || d1 < 0 || d1 > 9 || d2 < 0 || d2 > 9) {
      throw new DecoderError('Status line is invalid')
    }

    const code = d0 * 100 + d1 * 10 + d2
    cursor += 3

    let reasonStart = end
    let reasonEnd = end
    if (cursor < end) {
      const separator = bytes[cursor] ?? 0
      if (separator !== 0x20 && separator !== 0x09) {
        throw new DecoderError('Status line is invalid')
      }

      while (
        cursor < end &&
        (bytes[cursor] === 0x20 || bytes[cursor] === 0x09)
      ) {
        cursor += 1
      }

      reasonStart = cursor
      reasonEnd = end
      while (
        reasonEnd > reasonStart &&
        (bytes[reasonEnd - 1] === 0x20 || bytes[reasonEnd - 1] === 0x09)
      ) {
        reasonEnd -= 1
      }
    }

    if (major !== 0x31) throw new DecoderError('Version is unsupported')

    const version =
      minor === 0x31
        ? HttpVersion.HTTP_1_1
        : minor === 0x30
          ? HttpVersion.HTTP_1_0
          : new HttpVersion(1, minor - 0x30)
    const status = HttpResponseDecoder.statusFromBytes(
      code,
      bytes,
      reasonStart,
      reasonEnd,
    )
    return new HttpResponse(status, version)
  }

  /**
   * Resolves a status from raw reason bytes, reusing cached standard statuses
   * @param code parsed three-digit status code
   * @param bytes backing array
   * @param start first byte of the trimmed reason phrase
   * @param end exclusive end of the trimmed reason phrase
   */
  private static statusFromBytes(
    code: number,
    bytes: Uint8Array,
    start: number,
    end: number,
  ): HttpResponseStatus {
    const length = end - start
    if (length === 0) return HttpResponseStatus.valueOf(code)

    if (
      code === 200 &&
      length === 2 &&
      bytes[start] === 0x4f &&
      bytes[start + 1] === 0x4b
    ) {
      return HttpResponseStatus.OK
    }

    if (
      code === 204 &&
      length === 10 &&
      HttpObjectDecoder.matchesAscii(bytes, start, 'No Content')
    ) {
      return HttpResponseStatus.NO_CONTENT
    }

    if (
      code === 304 &&
      length === 12 &&
      HttpObjectDecoder.matchesAscii(bytes, start, 'Not Modified')
    ) {
      return HttpResponseStatus.NOT_MODIFIED
    }

    if (
      code === 404 &&
      length === 9 &&
      HttpObjectDecoder.matchesAscii(bytes, start, 'Not Found')
    ) {
      return HttpResponseStatus.NOT_FOUND
    }

    if (
      code === 101 &&
      length === 19 &&
      HttpObjectDecoder.matchesAscii(bytes, start, 'Switching Protocols')
    ) {
      return HttpResponseStatus.SWITCHING_PROTOCOLS
    }

    let high = 0
    for (let index = start; index < end; index++) {
      high |= bytes[index] ?? 0
    }

    const reason =
      (high & 0x80) === 0
        ? latin1Slice.call(bytes, start, end)
        : utf8Slice.call(bytes, start, end)
    return HttpResponseStatus.valueOf(code, reason)
  }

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
