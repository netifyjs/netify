import type { CompressionAlgorithm } from '../../../compression/index.ts'
import type { FullHttpResponse } from '../../message/full/response/index.ts'
import type { HttpRequest } from '../../message/request/index.ts'

/**
 * Settings for HttpCompressionHandler
 */
export type HttpCompressionOptions = {
  /**
   * Algorithms in server preference order, zstd then gzip by default
   */
  readonly algorithms?: readonly CompressionAlgorithm[]

  /**
   * Responses smaller than this many bytes stay raw, 512 by default
   */
  readonly minBytes?: number

  /**
   * Optional compression effort level
   */
  readonly level?: number

  /**
   * Decides whether a given request and response pair may be compressed
   */
  readonly filter?: (
    request: HttpRequest,
    response: FullHttpResponse,
  ) => boolean

  /**
   * Maximum pipelined requests tracked at once, 1024 by default
   */
  readonly maxPending?: number
}
