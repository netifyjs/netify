import type { FullHttpRequest } from '../request/index.ts'
import type { FullHttpResponse } from '../response/index.ts'

/**
 * A request or response that carries its entire body
 */
export type FullHttpMessage = FullHttpRequest | FullHttpResponse
