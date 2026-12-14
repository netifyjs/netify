import type { CompressionAlgorithm } from '../../../compression/index.ts'
import type { HttpHeaders } from '../../headers/index.ts'

/**
 * Negotiates the preferred content encoding from Accept-Encoding headers
 * @class
 */
export class EncodingNegotiator {
  /**
   * Most cached Accept-Encoding values kept per algorithm order
   */
  private static readonly maxCachedValues: number = 64

  /**
   * Longest Accept-Encoding string eligible for caching
   */
  private static readonly maxCachedLength: number = 64

  /**
   * Shared negotiation caches keyed by algorithm preference order
   */
  private static readonly caches: Map<
    string,
    Map<string, CompressionAlgorithm | null>
  > = new Map<string, Map<string, CompressionAlgorithm | null>>()

  /**
   * Configured algorithms in server preference order
   */
  private readonly algorithms: readonly CompressionAlgorithm[]

  /**
   * Cached negotiation outcomes for single Accept-Encoding header values
   */
  private readonly cache: Map<string, CompressionAlgorithm | null>

  /**
   * Scratch weight for zstd during negotiation
   */
  private zstdWeight: number

  /**
   * Scratch weight for gzip during negotiation
   */
  private gzipWeight: number

  /**
   * Scratch weight for wildcard during negotiation
   */
  private wildcardWeight: number

  /**
   * Sets up negotiation for an ordered list of algorithms
   * @param algorithms deduplicated algorithms in preference order
   */
  public constructor(algorithms: readonly CompressionAlgorithm[]) {
    this.algorithms = algorithms
    this.cache = EncodingNegotiator.cacheFor(algorithms)
    this.zstdWeight = -1
    this.gzipWeight = -1
    this.wildcardWeight = -1
  }

  /**
   * Picks the best encoding for a single Accept-Encoding header value using the bounded cache
   * @param value single Accept-Encoding header value
   */
  public negotiateSingle(value: string): CompressionAlgorithm | null {
    const cached = this.cache.get(value)
    if (cached !== undefined) return cached

    this.zstdWeight = -1
    this.gzipWeight = -1
    this.wildcardWeight = -1
    this.scanHeaderValue(value)
    const chosen = this.pickBest()

    if (
      value.length <= EncodingNegotiator.maxCachedLength &&
      this.cache.size < EncodingNegotiator.maxCachedValues
    ) {
      this.cache.set(value, chosen)
    }

    return chosen
  }

  /**
   * Picks the best mutually acceptable encoding from Accept-Encoding headers, or null
   * @param headers request headers containing Accept-Encoding
   */
  public negotiate(headers: HttpHeaders): CompressionAlgorithm | null {
    this.zstdWeight = -1
    this.gzipWeight = -1
    this.wildcardWeight = -1

    for (const headerValue of headers.getAll('accept-encoding')) {
      this.scanHeaderValue(headerValue)
    }

    return this.pickBest()
  }

  /**
   * Shared negotiation cache for an algorithm preference order
   * @param algorithms deduplicated algorithm list
   */
  private static cacheFor(
    algorithms: readonly CompressionAlgorithm[],
  ): Map<string, CompressionAlgorithm | null> {
    const key = algorithms.join(',')
    let cache = EncodingNegotiator.caches.get(key)
    if (cache === undefined) {
      cache = new Map<string, CompressionAlgorithm | null>()
      EncodingNegotiator.caches.set(key, cache)
    }

    return cache
  }

  /**
   * Parses every comma-separated coding inside one Accept-Encoding header value
   * @param headerValue raw header value
   */
  private scanHeaderValue(headerValue: string): void {
    const total = headerValue.length
    let start = 0

    while (start <= total) {
      let end = headerValue.indexOf(',', start)
      if (end === -1) end = total

      let memberStart = start
      let memberEnd = end
      while (
        memberStart < memberEnd &&
        EncodingNegotiator.isBlank(headerValue.charCodeAt(memberStart))
      ) {
        memberStart += 1
      }

      while (
        memberEnd > memberStart &&
        EncodingNegotiator.isBlank(headerValue.charCodeAt(memberEnd - 1))
      ) {
        memberEnd -= 1
      }

      start = end + 1
      if (memberStart >= memberEnd) continue

      const semi = headerValue.indexOf(';', memberStart)
      const hasSemi = semi !== -1 && semi < memberEnd
      let codingEnd = hasSemi ? semi : memberEnd
      while (
        codingEnd > memberStart &&
        EncodingNegotiator.isBlank(headerValue.charCodeAt(codingEnd - 1))
      ) {
        codingEnd -= 1
      }

      const coding = EncodingNegotiator.matchCoding(
        headerValue,
        memberStart,
        codingEnd,
      )
      if (coding === 0) continue

      const weight = hasSemi
        ? EncodingNegotiator.parseWeight(headerValue, semi + 1, memberEnd)
        : 1000
      if (weight < 0) continue

      if (coding === 1) {
        this.zstdWeight = EncodingNegotiator.mergeWeight(
          this.zstdWeight,
          weight,
        )
      } else if (coding === 2) {
        this.gzipWeight = EncodingNegotiator.mergeWeight(
          this.gzipWeight,
          weight,
        )
      } else {
        this.wildcardWeight = EncodingNegotiator.mergeWeight(
          this.wildcardWeight,
          weight,
        )
      }
    }
  }

  /**
   * Selects the preferred algorithm from accumulated weights, or null
   */
  private pickBest(): CompressionAlgorithm | null {
    let best: CompressionAlgorithm | null = null
    let bestWeight = 0

    for (const algorithm of this.algorithms) {
      const explicit = algorithm === 'zstd' ? this.zstdWeight : this.gzipWeight
      const weight =
        explicit !== -1
          ? explicit
          : this.wildcardWeight !== -1
            ? this.wildcardWeight
            : 0
      if (weight > bestWeight) {
        best = algorithm
        bestWeight = weight
      }
    }

    return best
  }

  /**
   * Space or tab
   * @param code character code to test
   */
  private static isBlank(code: number): boolean {
    return code === 0x20 || code === 0x09
  }

  /**
   * Classifies a coding token range as zstd, gzip, wildcard or unknown
   * @param text raw header value
   * @param start token start offset
   * @param end token end offset
   */
  private static matchCoding(
    text: string,
    start: number,
    end: number,
  ): 0 | 1 | 2 | 3 {
    const length = end - start
    if (length === 1) return text.charCodeAt(start) === 0x2a ? 3 : 0

    if (length === 4) {
      const first = text.charCodeAt(start) | 0x20
      const second = text.charCodeAt(start + 1) | 0x20
      const third = text.charCodeAt(start + 2) | 0x20
      const fourth = text.charCodeAt(start + 3) | 0x20
      if (
        first === 0x7a &&
        second === 0x73 &&
        third === 0x74 &&
        fourth === 0x64
      ) {
        return 1
      }

      if (
        first === 0x67 &&
        second === 0x7a &&
        third === 0x69 &&
        fourth === 0x70
      ) {
        return 2
      }

      return 0
    }

    if (length === 6) {
      if (
        (text.charCodeAt(start) | 0x20) === 0x78 &&
        text.charCodeAt(start + 1) === 0x2d &&
        (text.charCodeAt(start + 2) | 0x20) === 0x67 &&
        (text.charCodeAt(start + 3) | 0x20) === 0x7a &&
        (text.charCodeAt(start + 4) | 0x20) === 0x69 &&
        (text.charCodeAt(start + 5) | 0x20) === 0x70
      ) {
        return 2
      }
    }

    return 0
  }

  /**
   * Parses semicolon parameters for a scaled quality weight, or -1
   * @param text raw header value
   * @param from offset past the first semicolon
   * @param limit end offset of the member
   */
  private static parseWeight(
    text: string,
    from: number,
    limit: number,
  ): number {
    let weight = 1000
    let seenWeight = false
    let start = from

    while (start <= limit) {
      let end = text.indexOf(';', start)
      if (end === -1 || end > limit) end = limit

      let paramStart = start
      let paramEnd = end
      while (
        paramStart < paramEnd &&
        EncodingNegotiator.isBlank(text.charCodeAt(paramStart))
      ) {
        paramStart += 1
      }

      while (
        paramEnd > paramStart &&
        EncodingNegotiator.isBlank(text.charCodeAt(paramEnd - 1))
      ) {
        paramEnd -= 1
      }

      start = end + 1
      if (paramStart >= paramEnd) continue

      const equals = text.indexOf('=', paramStart)
      if (equals === -1 || equals >= paramEnd) continue

      let keyEnd = equals
      while (
        keyEnd > paramStart &&
        EncodingNegotiator.isBlank(text.charCodeAt(keyEnd - 1))
      ) {
        keyEnd -= 1
      }

      if (keyEnd - paramStart !== 1) continue
      const keyCode = text.charCodeAt(paramStart)
      if (keyCode !== 0x71 && keyCode !== 0x51) continue
      if (seenWeight) return -1

      let valueStart = equals + 1
      while (
        valueStart < paramEnd &&
        EncodingNegotiator.isBlank(text.charCodeAt(valueStart))
      ) {
        valueStart += 1
      }

      const parsed = EncodingNegotiator.parseQuality(text, valueStart, paramEnd)
      if (parsed < 0) return -1

      weight = parsed
      seenWeight = true
    }

    return weight
  }

  /**
   * Parses an RFC 9110 qvalue into an integer weight in 0..1000, or -1
   * @param text raw header value
   * @param start first character offset
   * @param end exclusive end offset
   */
  private static parseQuality(
    text: string,
    start: number,
    end: number,
  ): number {
    const length = end - start
    if (length === 0 || length > 5) return -1

    const first = text.charCodeAt(start)
    if (first === 0x30) {
      if (length === 1) return 0
      if (text.charCodeAt(start + 1) !== 0x2e) return -1

      let value = 0
      let scale = 100
      for (let index = start + 2; index < end; index++) {
        const digit = text.charCodeAt(index) - 0x30
        if (digit < 0 || digit > 9) return -1

        value += digit * scale
        scale = Math.trunc(scale / 10)
      }

      return value
    }

    if (first === 0x31) {
      if (length === 1) return 1000
      if (text.charCodeAt(start + 1) !== 0x2e) return -1

      for (let index = start + 2; index < end; index++) {
        if (text.charCodeAt(index) !== 0x30) return -1
      }

      return 1000
    }

    return -1
  }

  /**
   * Combines repeated weights for the same coding, keeping zero exclusions
   * @param current previous weight, or -1
   * @param incoming newly parsed weight
   */
  private static mergeWeight(current: number, incoming: number): number {
    if (current === -1) return incoming
    if (current === 0 || incoming === 0) return 0

    return incoming > current ? incoming : current
  }
}
