import { HttpHeaders } from '../../../headers/index.ts'
import type { HttpMethod } from '../../../method/index.ts'
import { HttpVersion } from '../../../version/index.ts'
import { HttpContent, type ContentSource } from '../../content/index.ts'
import { HttpRequest } from '../../request/index.ts'
import type { ByteBuf } from '../../../../../buffer/index.ts'

/**
 * A request with the head and entire body together
 * @class
 */
export class FullHttpRequest extends HttpRequest {
  /**
   * Whole body in one buffer
   */
  public readonly content: ByteBuf

  /**
   * Stored trailers, created lazily on first access
   */
  private trailersStore: HttpHeaders | null

  /**
   * Builds a complete request, with an empty body by default
   * @param method request method
   * @param uri path and query
   * @param content body as bytes or text
   * @param version defaults to HTTP/1.1
   * @param headers any to start with
   * @param trailers usually left empty
   */
  public constructor(
    method: HttpMethod,
    uri: string,
    content: ContentSource = HttpContent.empty,
    version: HttpVersion = HttpVersion.HTTP_1_1,
    headers: HttpHeaders = new HttpHeaders(),
    trailers?: HttpHeaders,
  ) {
    super(method, uri, version, headers)

    this.content = HttpContent.bufferOf(content)
    this.trailersStore = trailers ?? null
  }

  /**
   * Trailers from a chunked body, usually empty
   */
  public get trailers(): HttpHeaders {
    this.trailersStore ??= new HttpHeaders()
    return this.trailersStore
  }

  /**
   * Existing trailers without allocating an empty instance, or null
   */
  public get rawTrailers(): HttpHeaders | null {
    return this.trailersStore
  }
}
