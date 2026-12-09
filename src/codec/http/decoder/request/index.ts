import { DecoderError } from '../../../error/index.ts'
import { HttpHeaders } from '../../headers/index.ts'
import { HttpMethod } from '../../method/index.ts'
import { HttpRequest } from '../../message/request/index.ts'
import { HttpResponseStatus } from '../../status/index.ts'
import { HttpVersion } from '../../version/index.ts'
import { HttpDecoderError } from '../error/index.ts'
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
 * Server side decoder that reads HTTP/1.x requests
 * @class
 */
export class HttpRequestDecoder extends HttpObjectDecoder {
  /**
   * Builds a request head straight off raw request line bytes
   * @param bytes backing array
   * @param start first byte of the request line
   * @param end index just past the request line
   */
  protected override createMessageFromBytes(
    bytes: Uint8Array,
    start: number,
    end: number,
  ): HttpRequest {
    let first = start
    while (first < end && bytes[first] !== 0x20) first += 1
    if (first <= start || first >= end) {
      throw new DecoderError('Request line is invalid')
    }

    let second = first + 1
    while (second < end && bytes[second] !== 0x20) second += 1
    if (second <= first + 1 || second >= end) {
      throw new DecoderError('Request line is invalid')
    }

    const versionStart = second + 1
    if (end - versionStart !== 8) {
      throw new DecoderError('Request line is invalid')
    }

    const method = HttpRequestDecoder.methodFromBytes(bytes, start, first)
    if (method === null) throw new DecoderError('Request line is invalid')

    const version = HttpRequestDecoder.versionFromBytes(bytes, versionStart)
    if (version === null) throw new DecoderError('Request line is invalid')
    if (version.major !== 1) {
      throw new HttpDecoderError(
        'Version is unsupported',
        HttpResponseStatus.HTTP_VERSION_NOT_SUPPORTED,
      )
    }

    const uriStart = first + 1
    let uri: string
    if (second - uriStart === 1 && bytes[uriStart] === 0x2f) {
      uri = '/'
    } else {
      let high = 0
      for (let index = uriStart; index < second; index++) {
        const byte = bytes[index] ?? 0
        if (byte <= 0x20 || byte === 0x7f) {
          throw new DecoderError('Request line is invalid')
        }

        high |= byte
      }

      uri =
        (high & 0x80) === 0
          ? latin1Slice.call(bytes, uriStart, second)
          : utf8Slice.call(bytes, uriStart, second)
    }

    return new HttpRequest(method, uri, version)
  }

  /**
   * Matches a request method straight from bytes, or null if invalid
   * @param bytes backing array
   * @param start first byte of the method
   * @param end index just past the method
   */
  private static methodFromBytes(
    bytes: Uint8Array,
    start: number,
    end: number,
  ): HttpMethod | null {
    const length = end - start
    if (
      length === 3 &&
      bytes[start] === 0x47 &&
      bytes[start + 1] === 0x45 &&
      bytes[start + 2] === 0x54
    ) {
      return HttpMethod.GET
    }

    if (
      length === 4 &&
      bytes[start] === 0x50 &&
      bytes[start + 1] === 0x4f &&
      bytes[start + 2] === 0x53 &&
      bytes[start + 3] === 0x54
    ) {
      return HttpMethod.POST
    }

    if (
      length === 3 &&
      bytes[start] === 0x50 &&
      bytes[start + 1] === 0x55 &&
      bytes[start + 2] === 0x54
    ) {
      return HttpMethod.PUT
    }

    if (
      length === 6 &&
      bytes[start] === 0x44 &&
      bytes[start + 1] === 0x45 &&
      bytes[start + 2] === 0x4c &&
      bytes[start + 3] === 0x45 &&
      bytes[start + 4] === 0x54 &&
      bytes[start + 5] === 0x45
    ) {
      return HttpMethod.DELETE
    }

    if (
      length === 4 &&
      bytes[start] === 0x48 &&
      bytes[start + 1] === 0x45 &&
      bytes[start + 2] === 0x41 &&
      bytes[start + 3] === 0x44
    ) {
      return HttpMethod.HEAD
    }

    if (
      length === 5 &&
      bytes[start] === 0x50 &&
      bytes[start + 1] === 0x41 &&
      bytes[start + 2] === 0x54 &&
      bytes[start + 3] === 0x43 &&
      bytes[start + 4] === 0x48
    ) {
      return HttpMethod.PATCH
    }

    if (
      length === 7 &&
      bytes[start] === 0x4f &&
      bytes[start + 1] === 0x50 &&
      bytes[start + 2] === 0x54 &&
      bytes[start + 3] === 0x49 &&
      bytes[start + 4] === 0x4f &&
      bytes[start + 5] === 0x4e &&
      bytes[start + 6] === 0x53
    ) {
      return HttpMethod.OPTIONS
    }

    const table = HttpHeaders.tokenTable
    for (let index = start; index < end; index++) {
      const byte = bytes[index] ?? 0
      if (byte >= 128 || table[byte] !== 1) return null
    }

    return HttpMethod.of(latin1Slice.call(bytes, start, end))
  }

  /**
   * Matches an HTTP/X.Y version straight from 8 bytes, or null if invalid
   * @param bytes backing array
   * @param start first byte of the version
   */
  private static versionFromBytes(
    bytes: Uint8Array,
    start: number,
  ): HttpVersion | null {
    if (
      bytes[start] !== 0x48 ||
      bytes[start + 1] !== 0x54 ||
      bytes[start + 2] !== 0x54 ||
      bytes[start + 3] !== 0x50 ||
      bytes[start + 4] !== 0x2f ||
      bytes[start + 6] !== 0x2e
    ) {
      return null
    }

    const major = bytes[start + 5] ?? 0
    const minor = bytes[start + 7] ?? 0
    if (major === 0x31 && minor === 0x31) return HttpVersion.HTTP_1_1
    if (major === 0x31 && minor === 0x30) return HttpVersion.HTTP_1_0
    if (major < 0x30 || major > 0x39 || minor < 0x30 || minor > 0x39) {
      return null
    }

    return HttpVersion.parse(latin1Slice.call(bytes, start, start + 8))
  }

  /**
   * Builds a request head, refusing anything but HTTP/1.x
   * @param line first line of the request
   */
  protected createMessage(line: string): HttpRequest {
    const first = line.indexOf(' ')
    if (first <= 0) throw new DecoderError('Request line is invalid')

    const second = line.indexOf(' ', first + 1)
    if (second <= first + 1 || line.includes(' ', second + 1)) {
      throw new DecoderError('Request line is invalid')
    }

    const methodName = line.slice(0, first)
    const uri = line.slice(first + 1, second)
    const versionText = line.slice(second + 1)
    const method = HttpRequestDecoder.methodOf(methodName)
    if (method === null || !HttpRequest.isValidUri(uri)) {
      throw new DecoderError('Request line is invalid')
    }

    const version =
      versionText === 'HTTP/1.1'
        ? HttpVersion.HTTP_1_1
        : versionText === 'HTTP/1.0'
          ? HttpVersion.HTTP_1_0
          : HttpRequestDecoder.parseVersion(versionText)
    if (version === null) throw new DecoderError('Request line is invalid')
    if (version.major !== 1) {
      throw new HttpDecoderError(
        'Version is unsupported',
        HttpResponseStatus.HTTP_VERSION_NOT_SUPPORTED,
      )
    }

    return new HttpRequest(method, uri, version)
  }

  /**
   * Matches common methods before falling back to token validation
   * @param name raw method token
   */
  private static methodOf(name: string): HttpMethod | null {
    switch (name) {
      case 'GET':
        return HttpMethod.GET
      case 'POST':
        return HttpMethod.POST
      case 'PUT':
        return HttpMethod.PUT
      case 'DELETE':
        return HttpMethod.DELETE
      case 'HEAD':
        return HttpMethod.HEAD
      case 'OPTIONS':
        return HttpMethod.OPTIONS
      case 'PATCH':
        return HttpMethod.PATCH
      default:
        return HttpHeaders.isValidName(name) ? HttpMethod.of(name) : null
    }
  }

  /**
   * Parses an HTTP/X.Y version token strictly
   * @param text raw version field
   */
  private static parseVersion(text: string): HttpVersion | null {
    if (text.length !== 8 || !text.startsWith('HTTP/')) return null
    const major = text.charCodeAt(5)
    const minor = text.charCodeAt(7)
    if (
      major < 0x30 ||
      major > 0x39 ||
      text.charCodeAt(6) !== 0x2e ||
      minor < 0x30 ||
      minor > 0x39
    ) {
      return null
    }

    return HttpVersion.parse(text)
  }

  /**
   * Requests require CRLF line endings and refuse obsolete folding
   */
  protected override isStrict(): boolean {
    return true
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
