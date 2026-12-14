import type { ByteBuf } from '../../../../../buffer/index.ts'
import { DecoderError } from '../../../../error/index.ts'
import { HttpContent } from '../../../message/content/index.ts'
import type { HttpObject } from '../../../message/index.ts'
import { LastHttpContent } from '../../../message/last/index.ts'
import type { HttpHeaderBlock } from '../headers/index.ts'

/**
 * Decodes HTTP/1.x fixed-length, chunked and close-delimited message bodies
 * @class
 */
export class HttpChunkDecoder {
  /**
   * Cap on chunk size lines
   */
  private readonly maxLineLength: number

  /**
   * Biggest chunk piece passed on
   */
  private readonly maxChunkSize: number

  /**
   * Bytes left in a fixed body or the current chunk
   */
  private remaining: number

  /**
   * Sets up a body decoder with line and chunk piece caps
   * @param maxLineLength cap on chunk size lines
   * @param maxChunkSize biggest chunk piece passed on
   */
  public constructor(maxLineLength: number, maxChunkSize: number) {
    this.maxLineLength = maxLineLength
    this.maxChunkSize = maxChunkSize
    this.remaining = 0
  }

  /**
   * Sets the expected byte count for a fixed-length body
   * @param remaining total bytes expected
   */
  public setRemaining(remaining: number): void {
    this.remaining = remaining
  }

  /**
   * Resets remaining byte count between messages
   */
  public reset(): void {
    this.remaining = 0
  }

  /**
   * Passes on fixed-length bytes, returning true once LastHttpContent is emitted
   * @param input bytes gathered so far
   * @param out body chunks go here
   */
  public readFixed(input: ByteBuf, out: HttpObject[]): boolean {
    const size = Math.min(this.remaining, input.readableBytes)
    if (size === 0) return false

    const content = input.readSlice(size)
    this.remaining -= size
    if (this.remaining > 0) {
      out.push(new HttpContent(content))
      return false
    }

    out.push(new LastHttpContent(content))
    return true
  }

  /**
   * Reads a chunk size line and reports the next phase
   * @param input bytes gathered so far
   * @param block line reader holding scan state
   */
  public readChunkSize(
    input: ByteBuf,
    block: HttpHeaderBlock,
  ): 'pending' | 'trailers' | 'data' {
    const line = block.readLine(
      input,
      this.maxLineLength,
      'Chunk size is invalid',
      null,
      true,
    )
    if (line === null) return 'pending'

    const size = HttpChunkDecoder.parseSize(line)
    if (size === 0) return 'trailers'

    this.remaining = size
    return 'data'
  }

  /**
   * Passes chunk bytes on in pieces, returning true once the chunk finishes
   * @param input bytes gathered so far
   * @param out body chunks go here
   */
  public readChunkData(input: ByteBuf, out: HttpObject[]): boolean {
    const size = Math.min(
      this.remaining,
      input.readableBytes,
      this.maxChunkSize,
    )
    if (size === 0) return false

    out.push(new HttpContent(input.readSlice(size)))
    this.remaining -= size
    return this.remaining === 0
  }

  /**
   * Consumes the trailing CRLF after chunk data, returning true once complete
   * @param input bytes gathered so far
   * @param block line reader holding scan state
   */
  public readChunkEnd(input: ByteBuf, block: HttpHeaderBlock): boolean {
    const line = block.readLine(input, 0, 'Chunk is invalid', null, true)
    if (line === null) return false
    if (line !== '') throw new DecoderError('Chunk is invalid')

    return true
  }

  /**
   * Passes on everything as it comes in for close-delimited bodies
   * @param input bytes gathered so far
   * @param out body chunks go here
   */
  public readUntilClose(input: ByteBuf, out: HttpObject[]): void {
    if (!input.isReadable()) return

    out.push(new HttpContent(input.readSlice(input.readableBytes)))
  }

  /**
   * Parses the hexadecimal chunk size and validates any trailing extension
   * @param line chunk size line without CRLF
   */
  private static parseSize(line: string): number {
    const semi = line.indexOf(';')
    let sizeEnd = semi === -1 ? line.length : semi
    if (semi !== -1) {
      while (sizeEnd > 0) {
        const tail = line.charCodeAt(sizeEnd - 1)
        if (tail !== 0x20 && tail !== 0x09) break
        sizeEnd -= 1
      }
    }

    if (sizeEnd === 0 || sizeEnd > 13) {
      throw new DecoderError('Chunk size is invalid')
    }

    let size = 0
    for (let index = 0; index < sizeEnd; index++) {
      const code = line.charCodeAt(index)
      let digit: number
      if (code >= 0x30 && code <= 0x39) {
        digit = code - 0x30
      } else if (code >= 0x61 && code <= 0x66) {
        digit = code - 0x57
      } else if (code >= 0x41 && code <= 0x46) {
        digit = code - 0x37
      } else {
        throw new DecoderError('Chunk size is invalid')
      }

      size = size * 16 + digit
    }

    if (semi !== -1 && !HttpChunkDecoder.isValidExtension(line, semi + 1)) {
      throw new DecoderError('Chunk size is invalid')
    }

    return size
  }

  /**
   * Checks that a chunk extension has no CR, NUL or control characters
   * @param line chunk size line
   * @param start index right after the semicolon
   */
  private static isValidExtension(line: string, start: number): boolean {
    for (let index = start; index < line.length; index++) {
      const code = line.charCodeAt(index)
      if (code !== 0x09 && (code < 0x20 || code === 0x7f)) return false
    }

    return true
  }
}
