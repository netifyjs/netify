import { HttpHeaders } from '../../../headers/index.ts'
import type { HttpResponseStatus } from '../../../status/index.ts'
import { HttpVersion } from '../../../version/index.ts'
import { HttpContent, type ContentSource } from '../../content/index.ts'
import { HttpResponse } from '../../response/index.ts'
import type { ByteBuf } from '../../../../../buffer/index.ts'

/**
 * A response with the head and entire body together
 * @class
 */
export class FullHttpResponse extends HttpResponse {
  /**
   * Whole body in one buffer
   */
  public readonly content: ByteBuf

  /**
   * Stored trailers, created lazily on first access
   */
  private trailersStore: HttpHeaders | null

  /**
   * Builds a complete response, with an empty body by default
   * @param status code and phrase to send
   * @param content body as bytes or text
   * @param version defaults to HTTP/1.1
   * @param headers any to start with
   * @param trailers usually left empty
   */
  public constructor(
    status: HttpResponseStatus,
    content: ContentSource = HttpContent.empty,
    version: HttpVersion = HttpVersion.HTTP_1_1,
    headers: HttpHeaders = new HttpHeaders(),
    trailers?: HttpHeaders,
  ) {
    super(status, version, headers)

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
