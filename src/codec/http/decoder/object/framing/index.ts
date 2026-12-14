import { isIPv6 } from 'node:net'

import { DecoderError } from '../../../../error/index.ts'
import { HttpHeaders } from '../../../headers/index.ts'
import type { HttpMessage } from '../../../message/head/index.ts'
import { HttpRequest } from '../../../message/request/index.ts'
import { HttpResponseStatus } from '../../../status/index.ts'
import { HttpDecoderError } from '../../error/index.ts'

/**
 * Validates HTTP/1.x Host headers, Content-Length and Transfer-Encoding framing
 * @class
 */
export class HttpFraming {
  /**
   * Shared framing validator instance
   */
  public static readonly shared: HttpFraming = new HttpFraming()

  /**
   * Allowed ASCII bytes in an RFC 3986 reg-name outside percent encodings
   */
  private readonly hostTable: Uint8Array

  /**
   * Most recently validated Host header value
   */
  private lastValidHost: string

  /**
   * Builds the RFC 3986 host character lookup table
   */
  public constructor() {
    this.hostTable = HttpFraming.buildHostTable()
    this.lastValidHost = ''
  }

  /**
   * Content-Length or Transfer-Encoding
   * @param name header name in any case
   */
  public isFraming(name: string): boolean {
    const key = name.toLowerCase()

    return key === 'content-length' || key === 'transfer-encoding'
  }

  /**
   * Validates the Host header count and syntax on an inbound request
   * @param message inbound request head
   * @param hosts count of Host headers seen
   * @param hostValue last Host header value, or null
   */
  public validateHost(
    message: HttpRequest,
    hosts: number,
    hostValue: string | null,
  ): void {
    const validHost = message.version.keepAliveDefault
      ? hosts === 1
      : hosts <= 1
    if (
      !validHost ||
      (hosts === 1 && (hostValue === null || !this.isValidHost(hostValue)))
    ) {
      throw new HttpDecoderError(
        'Host header is invalid',
        HttpResponseStatus.BAD_REQUEST,
      )
    }
  }

  /**
   * Picks the body mode for Transfer-Encoding
   * @param message head carrying Transfer-Encoding
   * @param chunked chunked is the final coding
   * @param sized also had a Content-Length
   */
  public codedMode(
    message: HttpMessage,
    chunked: boolean,
    sized: boolean,
  ): 'chunked' | 'close' {
    const request = message instanceof HttpRequest
    if (request && sized) {
      throw new DecoderError('Transfer encoding and content length conflict')
    }

    if (request && !(chunked && message.version.keepAliveDefault)) {
      throw new HttpDecoderError(
        'Transfer encoding is unsupported',
        HttpResponseStatus.NOT_IMPLEMENTED,
      )
    }

    if (!chunked) return 'close'
    if (!sized) return 'chunked'

    message.headers.remove('content-length')
    return 'chunked'
  }

  /**
   * Chunked is the final coding, and alone for requests
   * @param codings the header values joined by commas
   * @param request whether this is an inbound request
   */
  public readCodings(codings: string, request: boolean): boolean {
    if (codings === 'chunked') return true

    const parts = codings.split(',')
    let first = -1
    for (let index = 0; index < parts.length; index++) {
      const coding = HttpHeaders.trim(parts[index] ?? '')
      if (!HttpHeaders.isValidName(coding)) {
        throw new DecoderError('Transfer encoding is invalid')
      }

      if (first === -1 && coding.toLowerCase() === 'chunked') first = index
    }

    if (request) return parts.length === 1 && first === 0
    return first === parts.length - 1
  }

  /**
   * Reads one agreed Content-Length
   * @param lengths the header values joined by commas
   */
  public readContentLength(lengths: string): number {
    if (!lengths.includes(',')) {
      const digits = HttpHeaders.trim(lengths)
      if (!HttpFraming.isLength(digits, null)) {
        throw new DecoderError('Content length is invalid')
      }

      const length = Number(digits)
      if (!Number.isSafeInteger(length)) {
        throw new DecoderError('Content length is invalid')
      }

      return length
    }

    let first: string | null = null
    for (const part of lengths.split(',')) {
      const digits = HttpHeaders.trim(part)
      if (!HttpFraming.isLength(digits, first)) {
        throw new DecoderError('Content length is invalid')
      }

      first = digits
    }

    const length = Number(first)
    if (!Number.isSafeInteger(length)) {
      throw new DecoderError('Content length is invalid')
    }

    return length
  }

  /**
   * Whether a Host header value matches RFC 9110 uri-host with optional port
   * @param value trimmed Host header value
   */
  public isValidHost(value: string): boolean {
    if (value.length === 0) return false
    if (value === this.lastValidHost) return true

    if (value.charCodeAt(0) === 0x5b) {
      const close = value.indexOf(']')
      if (close <= 1) return false
      if (!isIPv6(value.slice(1, close))) return false
      if (close === value.length - 1) {
        this.lastValidHost = value
        return true
      }

      if (value.charCodeAt(close + 1) !== 0x3a) return false

      const valid = HttpFraming.isValidPort(value, close + 2)
      if (valid) this.lastValidHost = value
      return valid
    }

    const colon = value.indexOf(':')
    let hostEnd = value.length
    if (colon !== -1) {
      if (colon === 0 || !HttpFraming.isValidPort(value, colon + 1)) {
        return false
      }

      hostEnd = colon
    }

    const table = this.hostTable
    for (let index = 0; index < hostEnd; index++) {
      const code = value.charCodeAt(index)
      if (code === 0x25) {
        if (
          index + 2 >= hostEnd ||
          !HttpFraming.isHexDigit(value.charCodeAt(index + 1)) ||
          !HttpFraming.isHexDigit(value.charCodeAt(index + 2))
        ) {
          return false
        }

        index += 2
        continue
      }

      if (code >= 128 || table[code] !== 1) return false
    }

    this.lastValidHost = value
    return true
  }

  /**
   * Digits matching the earlier length
   * @param digits one Content-Length member
   * @param first the earlier member, or null
   */
  private static isLength(digits: string, first: string | null): boolean {
    if (first !== null) return digits === first
    if (digits === '') return false

    for (let index = 0; index < digits.length; index++) {
      const code = digits.charCodeAt(index)
      if (code < 0x30 || code > 0x39) return false
    }

    return true
  }

  /**
   * Builds the lookup table for RFC 3986 reg-name bytes
   */
  private static buildHostTable(): Uint8Array {
    const table = new Uint8Array(128)
    for (let code = 0x30; code <= 0x39; code++) table[code] = 1
    for (let code = 0x41; code <= 0x5a; code++) table[code] = 1
    for (let code = 0x61; code <= 0x7a; code++) table[code] = 1
    for (const symbol of "-._~!$&'()*+,;=") {
      table[symbol.charCodeAt(0)] = 1
    }

    return table
  }

  /**
   * Whether a port substring is digits only within 0..65535
   * @param value full Host header value
   * @param start index right after the colon
   */
  private static isValidPort(value: string, start: number): boolean {
    const length = value.length - start
    if (length <= 0 || length > 5) return false

    let port = 0
    for (let index = start; index < value.length; index++) {
      const code = value.charCodeAt(index)
      if (code < 0x30 || code > 0x39) return false

      port = port * 10 + (code - 0x30)
    }

    return port <= 65_535
  }

  /**
   * Whether a character code is an ASCII hex digit
   * @param code UTF-16 code unit
   */
  private static isHexDigit(code: number): boolean {
    return (
      (code >= 0x30 && code <= 0x39) ||
      (code >= 0x41 && code <= 0x46) ||
      (code >= 0x61 && code <= 0x66)
    )
  }
}
