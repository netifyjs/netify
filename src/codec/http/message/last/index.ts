import { HttpHeaders } from '../../headers/index.ts'
import { HttpContent, type ContentSource } from '../content/index.ts'

/**
 * Final body chunk, which can also carry trailers
 * @class
 */
export class LastHttpContent extends HttpContent {
  /**
   * Stored trailers, created lazily on first access
   */
  private trailersStore: HttpHeaders | null

  /**
   * Builds the final chunk, empty by default
   * @param content last bytes of the body
   * @param trailers trailing headers, none by default
   */
  public constructor(
    content: ContentSource = HttpContent.empty,
    trailers?: HttpHeaders,
  ) {
    super(content)

    this.trailersStore = trailers ?? null
  }

  /**
   * Headers sent after a chunked body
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
