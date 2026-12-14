import type { HttpContent } from '../content/index.ts'
import type { HttpMessage } from '../head/index.ts'

/**
 * Anything the HTTP codecs pass along, a head or a piece of body
 */
export type HttpObject = HttpMessage | HttpContent
