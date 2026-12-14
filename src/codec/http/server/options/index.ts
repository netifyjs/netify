import type { HttpDecoderOptions } from '../../decoder/object/options/index.ts'

/**
 * Server codec settings
 */
export type HttpServerCodecOptions = HttpDecoderOptions & {
  /**
   * Answer bad requests before closing, on by default
   */
  readonly answerBadRequests?: boolean

  /**
   * Milliseconds an idle keep-alive connection stays open between requests, 0 for off
   */
  readonly keepAliveTimeout?: number

  /**
   * Responses served on one connection before closing, 0 for unlimited
   */
  readonly maxRequestsPerConnection?: number
}
