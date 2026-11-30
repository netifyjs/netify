import type { HttpMessage } from './head/index.ts'
import type { HttpContent } from './content/index.ts'

export { HttpContent } from './content/index.ts'
export type { ContentSource } from './content/index.ts'
export { FullHttpRequest, FullHttpResponse } from './full/index.ts'
export type { FullHttpMessage } from './full/index.ts'
export { HttpMessage } from './head/index.ts'
export { LastHttpContent } from './last/index.ts'
export { HttpRequest } from './request/index.ts'
export { HttpResponse } from './response/index.ts'

/**
 * Anything the HTTP codecs pass along, a head or a piece of body
 */
export type HttpObject = HttpMessage | HttpContent
